import { StartedPostgreSqlContainer } from "@testcontainers/postgresql"
import { readdirSync } from "fs"
import { join } from "path"
import { Client, Pool } from "pg"
import { setupTestDatabase } from "./helpers/postgres"

/**
 * Runs the real migrations against a server where the app's roles already
 * exist.
 *
 * Roles are cluster-wide, so they can outlive the database that created them,
 * or be created by whatever provisions the server. The init migration used a
 * bare CREATE ROLE, which failed with `role "gtfs" already exists`, rolled the
 * whole migration back, and kept the API and the GTFS import from starting.
 */
describe("init migration with pre-existing roles", () => {
  let pool: Pool
  let container: StartedPostgreSqlContainer

  beforeAll(async () => {
    const db = await setupTestDatabase({
      beforeMigrate: async (adminUrl) => {
        const admin = new Client({ connectionString: adminUrl.toString() })
        await admin.connect()
        try {
          // gtfs exists with the intended attributes; gtfs_import exists with
          // the wrong ones, which the migration has to correct.
          await admin.query("CREATE ROLE gtfs NOLOGIN")
          await admin.query("CREATE ROLE gtfs_import LOGIN NOBYPASSRLS")
        } finally {
          await admin.end()
        }
      },
    })
    container = db.postgresContainer
    pool = new Pool({ connectionString: db.connectionUrl.toString() })
  }, 120_000)

  afterAll(async () => {
    await pool?.end()
    await container?.stop()
  })

  it("applies every migration", async () => {
    const { rows } = await pool.query<{ version: string }>(
      "SELECT version FROM schema_migrations ORDER BY version",
    )
    const expected = readdirSync(join(__dirname, "../../db/migrations"))
      .filter((file) => file.endsWith(".sql"))
      .map((file) => file.split("_")[0])
      .sort()
    expect(expected.length).toBeGreaterThan(0)
    expect(rows.map((r) => r.version)).toEqual(expected)
  })

  it("gives both roles their intended attributes", async () => {
    const { rows } = await pool.query(
      `SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolinherit,
              rolreplication, rolbypassrls, rolcanlogin, rolconnlimit
         FROM pg_roles
        WHERE rolname IN ('gtfs', 'gtfs_import')
        ORDER BY rolname`,
    )
    const intended = {
      rolsuper: false,
      rolcreatedb: false,
      rolcreaterole: false,
      rolinherit: false,
      rolreplication: false,
      rolcanlogin: false,
      rolconnlimit: -1,
    }
    expect(rows).toEqual([
      { rolname: "gtfs", rolbypassrls: false, ...intended },
      { rolname: "gtfs_import", rolbypassrls: true, ...intended },
    ])
  })

  it("grants both roles access to the tables", async () => {
    const { rows } = await pool.query(
      `SELECT r.rolname,
              has_table_privilege(r.rolname, 'public.stop_times', 'SELECT') AS can_select,
              has_table_privilege(r.rolname, 'public.stop_times', 'INSERT') AS can_insert
         FROM pg_roles r
        WHERE r.rolname IN ('gtfs', 'gtfs_import')
        ORDER BY r.rolname`,
    )
    expect(rows).toEqual([
      { rolname: "gtfs", can_select: true, can_insert: true },
      { rolname: "gtfs_import", can_select: true, can_insert: true },
    ])
  })
})
