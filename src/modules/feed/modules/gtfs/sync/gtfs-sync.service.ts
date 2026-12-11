import { Inject, Injectable } from "@nestjs/common"
import * as csv from "fast-csv"
import * as fs from "fs"
import { PinoLogger } from "nestjs-pino"
import { tmpdir } from "node:os"
import { pipeline } from "node:stream/promises"
import * as path from "path"
import { PoolClient } from "pg"
import { from as copyFrom } from "pg-copy-streams"
import { env } from "src/env"
import { FEED_CONTEXT } from "../../../feed-context"
import type {
  FeedContext,
  SyncOptions,
} from "../../../interfaces/feed-provider.interface"
import type { GtfsConfig } from "../config"
import { GTFS_TABLES, GtfsDbService } from "../gtfs-db.service"
import { FeedValidationError, SyncLockError } from "../gtfs.errors"
import { CSV_PARSE_OPTIONS } from "./const"
import { GtfsValidatorService } from "./gtfs-validator.service"
import { SyncPostProcessor } from "./interface/sync-post-processor.interface"
import { InterpolateEmptyStopTimesPostProcessor } from "./postprocessors/interpolate-stop-times"
import { RecordMaxStopTimePostProcessor } from "./postprocessors/record-max-stop-time"
import { VacuumTablesPostProcessor } from "./postprocessors/vacuum-tables"
import { getImportMetadataCount } from "./queries/get-import-metadata-count.queries"
import { getImportMetadata } from "./queries/get-import-metadata.queries"
import { upsertImportMetadata } from "./queries/upsert-import-metadata.queries"
import { WebResourceMetadata, WebResourceService } from "./web-resource.service"
import { ZipFileService } from "./zip-file.service"

// How long a sync lock may be held before another sync treats it as abandoned.
// Comfortably longer than any real import (they run in minutes), and short
// enough that the next nightly sync recovers on its own.
export const STALE_SYNC_LOCK_SECONDS = 6 * 60 * 60

/**
 * Takes the sync lock for a feed, reclaiming it if the previous holder left it
 * behind. Exported so tests can exercise the real statement.
 *
 * $1 = feed code, $2 = seconds after which a held lock counts as abandoned.
 * Returns no rows when a live sync still holds the lock. `xmax <> 0` is true
 * when the row was updated rather than inserted, i.e. a lock was reclaimed.
 * The returned `locked_at` identifies this holder, so the release can tell
 * its own lock from one a later sync has since reclaimed. It comes back as
 * text: the column has microsecond precision, and the driver would otherwise
 * turn it into a JS Date, which keeps only milliseconds and never matches.
 * The text is fixed-format UTC so it reads back the same whatever the
 * session's DateStyle and TimeZone are.
 */
export const OBTAIN_SYNC_LOCK_SQL = `INSERT INTO sync_lock (feed_code) VALUES ($1)
   ON CONFLICT (feed_code) DO UPDATE SET locked_at = now()
     WHERE sync_lock.locked_at < now() - ($2 * interval '1 second')
   RETURNING xmax <> 0 AS reclaimed,
     to_char(locked_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS locked_at`

/**
 * Releases the sync lock only if it is still the one this holder took.
 * $1 = feed code, $2 = the `locked_at` text that OBTAIN_SYNC_LOCK_SQL returned.
 */
export const RELEASE_SYNC_LOCK_SQL =
  "DELETE FROM sync_lock WHERE feed_code = $1 AND locked_at = $2::timestamptz"

@Injectable()
export class GtfsSyncService {
  private readonly feedCode: string
  // Set only while this instance holds the lock, to the locked_at it wrote.
  private heldLockAt: string | null = null
  private readonly config: GtfsConfig

  constructor(
    @Inject(FEED_CONTEXT) { feedCode, config }: FeedContext<GtfsConfig>,
    private readonly webResourceService: WebResourceService,
    private readonly gtfsValidatorService: GtfsValidatorService,
    private readonly zipFileService: ZipFileService,
    private readonly db: GtfsDbService,
    private readonly logger: PinoLogger,
  ) {
    this.logger.setContext(`${GtfsSyncService.name}[${feedCode}]`)
    this.feedCode = feedCode
    this.config = config
  }

  async hasEverSynced() {
    const [{ count }] = await getImportMetadataCount.run(
      {
        feedCode: this.feedCode,
      },
      this.db,
    )
    return count > 0
  }

  private partitionOf(table: string) {
    // Quote so feed codes containing hyphens (or other characters that aren't
    // valid in unquoted SQL identifiers) don't break partition DDL/DML. All
    // callers use this only as a SQL identifier, so the surrounding quotes
    // are safe to bake in here.
    return `"${table}__${this.feedCode}"`
  }

  private async createPartitions() {
    const conn = await this.db.obtainConnection()

    try {
      for (const table of GTFS_TABLES) {
        await conn.query(
          `CREATE TABLE IF NOT EXISTS ${this.partitionOf(table)} PARTITION OF ${table} FOR VALUES IN ('${this.feedCode}')`,
        )
      }
    } finally {
      conn.release()
    }
  }

  private async isResourceNewer({
    lastModified,
    etag,
    hash,
  }: WebResourceMetadata) {
    const [currentImportMetadata] = await getImportMetadata.run(
      { feedCode: this.feedCode },
      this.db,
    )
    if (!currentImportMetadata) {
      return true
    }

    if (hash && currentImportMetadata.hash) {
      return hash !== currentImportMetadata.hash
    }

    if (lastModified) {
      return lastModified > (currentImportMetadata.last_modified ?? new Date(0))
    }

    if (etag) {
      return etag !== currentImportMetadata.etag
    }

    return true
  }

  /** Returns true when the feed's data was actually replaced. */
  async import(opts?: SyncOptions): Promise<boolean> {
    const url = this.config.static.url
    this.logger.info({ url }, "Starting import of feed")

    try {
      await this.obtainSyncLock()
    } catch (e: any) {
      if (opts?.force) {
        this.logger.warn(
          { err: e },
          "Could not obtain sync lock, but proceeding because force option was specified",
        )
      } else {
        throw e
      }
    }

    const directory = path.join(tmpdir(), "gtfs-import")

    try {
      // Before anything that can fail: a feed whose download fails still
      // gets its (empty) tables, so queries that ask every feed, like
      // GET /feeds, don't throw on it.
      await this.createPartitions()

      const resourceMetadata =
        await this.webResourceService.getResourceMetadata(
          url,
          this.config.static.headers,
        )

      this.logger.info(
        {
          lastModified: resourceMetadata.lastModified?.toISOString() ?? null,
          etag: resourceMetadata.etag ?? null,
          hash: resourceMetadata.hash ?? null,
        },
        "GTFS zip metadata",
      )

      if (!opts?.force) {
        const isNewer = await this.isResourceNewer(resourceMetadata)
        if (!isNewer) {
          this.logger.info("Feed is not newer; import not required")
          return false
        }
      }

      if (fs.existsSync(directory)) {
        await fs.promises.rm(directory, { recursive: true, force: true })
      }

      fs.mkdirSync(directory)

      const zipDirectory = path.join(directory, "gtfs")

      this.logger.info(`Downloading and unzipping GTFS feed to ${zipDirectory}`)

      await this.zipFileService.downloadAndExtract(
        this.config.static,
        zipDirectory,
      )

      const validationResult =
        await this.gtfsValidatorService.validateFeed(zipDirectory)

      if (!validationResult.isValid) {
        throw new FeedValidationError(validationResult.errors)
      }

      this.logger.info("Importing GTFS feed")
      await this.importFromDirectory(zipDirectory)

      this.logger.info("Updating import metadata")
      await upsertImportMetadata.run(
        {
          etag: resourceMetadata.etag,
          lastModified: resourceMetadata.lastModified,
          hash: resourceMetadata.hash,
          feedCode: this.feedCode,
        },
        this.db,
      )

      await this.runPostProcessors()

      return true
    } finally {
      await this.releaseSyncLock()

      this.logger.info("Cleaning up")
      await fs.promises.rm(directory, { recursive: true, force: true })
    }
  }

  private async obtainSyncLock() {
    let result: { rows: any[]; rowCount: number }

    try {
      result = await this.db.query(OBTAIN_SYNC_LOCK_SQL, [
        this.feedCode,
        STALE_SYNC_LOCK_SECONDS,
      ])
    } catch (e: any) {
      throw new SyncLockError(this.feedCode, e.message)
    }

    if (result.rowCount === 0) {
      throw new SyncLockError(
        this.feedCode,
        `a sync started less than ${STALE_SYNC_LOCK_SECONDS}s ago is still holding it`,
      )
    }

    this.heldLockAt = result.rows[0]?.locked_at ?? null

    if (result.rows[0]?.reclaimed) {
      this.logger.warn(
        `Reclaimed a stale sync lock for feed ${this.feedCode}; ` +
          `a previous sync most likely exited without releasing it`,
      )
    }
  }

  private async releaseSyncLock() {
    // Only delete the row this instance wrote. An import that overruns the
    // stale threshold has its lock reclaimed by the next sync; without this
    // check its finally would delete the new holder's lock and let a third
    // import start alongside the second.
    if (this.heldLockAt === null) {
      return
    }

    const lockedAt = this.heldLockAt
    this.heldLockAt = null

    const result = await this.db.query(RELEASE_SYNC_LOCK_SQL, [
      this.feedCode,
      lockedAt,
    ])

    if (result.rowCount === 0) {
      this.logger.warn(
        `Sync lock for feed ${this.feedCode} was reclaimed by another sync ` +
          `before this one finished; leaving it alone`,
      )
    }
  }

  private async importFromDirectory(directory: string) {
    await this.db.tx(async (client) => {
      await client.query("SET LOCAL ROLE gtfs_import")

      for (const table of GTFS_TABLES) {
        this.logger.info(`Deleting existing data from ${table}`)
        await client.query(`TRUNCATE ONLY ${this.partitionOf(table)}`)
      }

      await this.importFeedInfo(client, path.join(directory, "feed_info.txt"))
      await this.importAgency(client, path.join(directory, "agency.txt"))
      await this.importCalendar(client, path.join(directory, "calendar.txt"))
      await this.importCalendarDates(
        client,
        path.join(directory, "calendar_dates.txt"),
      )
      await this.importRoutes(client, path.join(directory, "routes.txt"))
      await this.importStops(client, path.join(directory, "stops.txt"))
      await this.importTrips(client, path.join(directory, "trips.txt"))
      await this.importStopTimes(client, path.join(directory, "stop_times.txt"))
      await this.importFrequencies(
        client,
        path.join(directory, "frequencies.txt"),
      )

      this.logger.info("Committing changes to database")
    })

    this.logger.info("Import done")
  }

  private async runPostProcessors() {
    this.logger.info("Running post-processing tasks")

    const postProcessors: SyncPostProcessor[] = [
      new InterpolateEmptyStopTimesPostProcessor(),
      new RecordMaxStopTimePostProcessor(),
      new VacuumTablesPostProcessor(),
    ]

    for (const processor of postProcessors) {
      this.logger.info(`Running ${processor.constructor.name}`)
      await processor.process(this.db, {
        feedCode: this.feedCode,
        config: this.config,
      })
    }
  }

  private flushEmptyStrings(row: any) {
    for (const key in row) {
      if (row[key] === "") {
        row[key] = null
      }
    }

    return row
  }

  private async importGtfsFile(
    client: PoolClient,
    tableName: string,
    filePath: string,
    mapRow: (row: any) => any,
  ): Promise<void> {
    if (!fs.existsSync(filePath)) {
      this.logger.warn(
        { file: path.basename(filePath) },
        "Skipping table; file not found",
      )
      return Promise.resolve()
    }

    this.logger.info(`Importing ${tableName}`)

    const outputRow = (row: any) =>
      this.flushEmptyStrings({
        feed_code: this.feedCode,
        ...mapRow(row),
      })

    if (env.string("GTFS_IMPORT_METHOD") === "insert") {
      await this.importGtfsWithInsert(client, tableName, filePath, outputRow)
    } else {
      await this.importGtfsWithCopy(client, tableName, filePath, outputRow)
    }
  }

  private async importGtfsWithCopy(
    client: PoolClient,
    tableName: string,
    filePath: string,
    mapRow: (row: any) => any,
  ) {
    const columns = Object.keys(mapRow({}))
    const ingestStream = client.query(
      copyFrom(
        `COPY ${this.partitionOf(tableName)}(${columns.join(",")}) FROM STDIN (FORMAT csv, HEADER true)`,
      ),
    )

    let importedRows = 0
    let lastLoggedCount = 0
    let lastLoggedAt = performance.now()
    const logStatus = () => {
      if (importedRows === lastLoggedCount) {
        return
      }

      const rate = Math.floor(
        (importedRows - lastLoggedCount) /
          ((performance.now() - lastLoggedAt) / 1000),
      )

      this.logger.info(
        { tableName, rows: importedRows, rowsPerSecond: rate },
        `Imported ${importedRows.toLocaleString()} ${tableName} rows (${rate.toLocaleString()} rows/s)`,
      )

      lastLoggedCount = importedRows
      lastLoggedAt = performance.now()
    }

    const statusUpdateInterval: NodeJS.Timeout = setInterval(
      logStatus.bind(this),
      1000,
    )

    try {
      await pipeline(
        fs.createReadStream(filePath),
        csv.parse(CSV_PARSE_OPTIONS),
        csv.format({
          headers: true,
          transform: mapRow,
        }),
        async function* (source) {
          for await (const chunk of source) {
            const rows = chunk.toString().split("\n").length - 1
            importedRows += rows
            yield chunk
          }
        },
        ingestStream,
      )

      logStatus()
    } finally {
      clearInterval(statusUpdateInterval)
    }
  }

  private async importGtfsWithInsert(
    client: PoolClient,
    tableName: string,
    filePath: string,
    mapRow: (row: any) => any,
  ) {
    const batchSize = env.int("GTFS_IMPORT_BATCH_SIZE", 5000)

    let completedRows = 0
    const insertRows = async (rows: any[]) => {
      this.logger.info(
        {
          tableName,
          rows: rows.length,
          fromRow: completedRows,
          toRow: completedRows + rows.length,
        },
        `Inserting ${rows.length.toLocaleString()} ${tableName} rows ${completedRows.toLocaleString()} - ${(completedRows + rows.length).toLocaleString()}`,
      )

      const columns = Object.keys(rows[0])
      const valuePlaceholders: string[] = []
      const allValues: any[] = []

      for (let i = 0; i < rows.length; i++) {
        const values = columns.map((column) => rows[i][column])
        const offset = i * columns.length
        valuePlaceholders.push(
          `(${columns.map((_, j) => `$${offset + j + 1}`).join(",")})`,
        )
        allValues.push(...values)
      }

      await client.query(
        `INSERT INTO ${this.partitionOf(tableName)} (${columns.join(",")}) VALUES ${valuePlaceholders.join(",")}`,
        allValues,
      )

      completedRows += rows.length
    }

    const batch: any[] = []
    await pipeline(
      fs.createReadStream(filePath),
      csv.parse(CSV_PARSE_OPTIONS),
      async (rows: AsyncIterable<any>) => {
        for await (const item of rows) {
          batch.push(mapRow(item))
          if (batch.length >= batchSize) {
            await insertRows(batch)
            batch.length = 0
          }
        }
      },
    )

    if (batch.length > 0) {
      await insertRows(batch)
    }
  }

  private importFeedInfo(
    client: PoolClient,
    feedInfoPath: string,
  ): Promise<void> {
    return this.importGtfsFile(client, "feed_info", feedInfoPath, (row) => ({
      feed_publisher_name: row.feed_publisher_name,
      feed_publisher_url: row.feed_publisher_url,
      feed_lang: row.feed_lang,
      feed_start_date: row.feed_start_date,
      feed_end_date: row.feed_end_date,
      feed_version: row.feed_version,
    }))
  }

  private valueOrDefault<T>(value: T, defaultValue: string): T | string {
    if (
      value === null ||
      value === undefined ||
      (typeof value === "string" && value.trim() === "")
    ) {
      return defaultValue
    }
    return value
  }

  private importAgency(client: PoolClient, agencyPath: string): Promise<void> {
    return this.importGtfsFile(client, "agency", agencyPath, (row) => ({
      agency_id: this.valueOrDefault(row.agency_id, "1"),
      agency_name: row.agency_name,
      agency_url: row.agency_url,
      agency_timezone: row.agency_timezone,
      agency_lang: row.agency_lang,
      agency_phone: row.agency_phone,
      agency_fare_url: row.agency_fare_url,
      agency_email: row.agency_email,
    }))
  }

  private importCalendar(
    client: PoolClient,
    calendarPath: string,
  ): Promise<void> {
    return this.importGtfsFile(client, "calendar", calendarPath, (row) => ({
      service_id: row.service_id,
      monday: row.monday,
      tuesday: row.tuesday,
      wednesday: row.wednesday,
      thursday: row.thursday,
      friday: row.friday,
      saturday: row.saturday,
      sunday: row.sunday,
      start_date: row.start_date,
      end_date: row.end_date,
    }))
  }

  private importCalendarDates(
    client: PoolClient,
    calendarDatesPath: string,
  ): Promise<void> {
    return this.importGtfsFile(
      client,
      "calendar_dates",
      calendarDatesPath,
      (row) => ({
        service_id: row.service_id,
        date: row.date,
        exception_type: row.exception_type,
      }),
    )
  }

  private async importRoutes(
    client: PoolClient,
    routesPath: string,
  ): Promise<void> {
    const {
      rows: [{ agency_id: defaultAgencyId }],
    } = await client.query(
      "SELECT agency_id FROM agency WHERE feed_code = $1 LIMIT 1",
      [this.feedCode],
    )

    return this.importGtfsFile(client, "routes", routesPath, (row) => ({
      route_id: row.route_id,
      agency_id: this.valueOrDefault(row.agency_id, defaultAgencyId),
      route_short_name: row.route_short_name,
      route_long_name: row.route_long_name,
      route_color: row.route_color,
    }))
  }

  private importStops(client: PoolClient, stopsPath: string): Promise<void> {
    return this.importGtfsFile(client, "stops", stopsPath, (row) => ({
      stop_id: row.stop_id,
      stop_code: row.stop_code,
      stop_name: row.stop_name,
      stop_lat: row.stop_lat,
      stop_lon: row.stop_lon,
    }))
  }

  private importStopTimes(
    client: PoolClient,
    stopTimesPath: string,
  ): Promise<void> {
    return this.importGtfsFile(client, "stop_times", stopTimesPath, (row) => ({
      trip_id: row.trip_id,
      arrival_time: row.arrival_time,
      departure_time: row.departure_time,
      stop_id: row.stop_id,
      stop_sequence: row.stop_sequence,
      stop_headsign: row.stop_headsign,
      shape_dist_traveled: row.shape_dist_traveled,
    }))
  }

  private importTrips(client: PoolClient, tripsPath: string): Promise<void> {
    return this.importGtfsFile(client, "trips", tripsPath, (row) => ({
      route_id: row.route_id,
      service_id: row.service_id,
      trip_id: row.trip_id,
      trip_headsign: row.trip_headsign,
      direction_id: row.direction_id,
    }))
  }

  private importFrequencies(
    client: PoolClient,
    frequenciesPath: string,
  ): Promise<void> {
    return this.importGtfsFile(
      client,
      "frequencies",
      frequenciesPath,
      (row) => ({
        trip_id: row.trip_id,
        start_time: row.start_time,
        end_time: row.end_time,
        headway_secs: row.headway_secs,
        exact_times: row.exact_times,
      }),
    )
  }
}
