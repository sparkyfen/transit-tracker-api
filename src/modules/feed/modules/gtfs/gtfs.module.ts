import { Logger, Module } from "@nestjs/common"
import { Pool } from "pg"
import { env } from "src/env"
import { DateTimeModule } from "src/modules/datetime/datetime.module"
import { FeedCacheModule } from "../feed-cache/feed-cache.module"
import { PG_POOL } from "./const"
import { GtfsDbService } from "./gtfs-db.service"
import { GtfsMetricsService } from "./gtfs-metrics.service"
import { GtfsRealtimeService } from "./gtfs-realtime.service"
import { GtfsService } from "./gtfs.service"
import { GtfsSyncService } from "./sync/gtfs-sync.service"
import { GtfsValidatorService } from "./sync/gtfs-validator.service"
import { WebResourceService } from "./sync/web-resource.service"
import { ZipFileService } from "./sync/zip-file.service"

@Module({
  imports: [FeedCacheModule, DateTimeModule],
  providers: [
    ZipFileService,
    WebResourceService,
    GtfsService,
    GtfsDbService,
    GtfsRealtimeService,
    GtfsValidatorService,
    GtfsSyncService,
    GtfsMetricsService,
    {
      provide: PG_POOL,
      useFactory: () => createGtfsPool(env.string("DATABASE_URL")),
    },
  ],
  exports: [GtfsService],
})
export class GtfsModule {}

/**
 * pg-pool listens for errors only on idle clients, and removes that listener
 * while a client is checked out. A connection that dies while checked out
 * (Postgres restarting mid-sync, say) then emits 'error' with no listener,
 * which crashes the process. So every client gets its own listener when it
 * connects, whatever code later holds it. Its queries still reject, and the
 * pool discards the client when it's released.
 */
export function createGtfsPool(connectionString?: string): Pool {
  const logger = new Logger("PgPoolFactory")

  const pool = new Pool({
    max: 2,
    connectionString,
  })

  pool.on("error", (err) => {
    logger.warn(`Unexpected error on idle client: ${err.message}\n${err.stack}`)
  })

  pool.on("connect", (client) => {
    client.on("error", (err) => {
      logger.warn(`Error on database connection: ${err.message}`)
    })
  })

  return pool
}
