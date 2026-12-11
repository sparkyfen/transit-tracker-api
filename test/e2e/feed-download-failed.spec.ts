import { INestApplication } from "@nestjs/common"
import { WsAdapter } from "@nestjs/platform-ws"
import { Test } from "@nestjs/testing"
import { StartedPostgreSqlContainer } from "@testcontainers/postgresql"
import { RedisContainer, StartedRedisContainer } from "@testcontainers/redis"
import ms from "ms"
import { AppModule } from "src/app.module"
import { SyncCommand } from "src/commands/sync.command"
import request from "supertest"
import { promisify } from "util"
import { setupFakeGtfsServer } from "./helpers/gtfs-server"
import { setupTestDatabase } from "./helpers/postgres"

// Nothing listens on port 9, so every request to unreachablefeed fails the
// way a download from a server that's down does.
const FEEDS_CONFIG = `
feeds:
  testfeed:
    name: Test Feed
    gtfs:
      static:
        url: http://127.0.0.1:3123/feeds/gtfs-feed.zip
        headers:
          Authorization: fake-auth
  unreachablefeed:
    name: Unreachable Feed
    gtfs:
      static:
        url: http://127.0.0.1:9/feeds/gtfs-feed.zip
`

/**
 * A GTFS feed whose first download fails never got its per-feed tables when
 * they were only created after the download. Every query against it then
 * threw, and GET /feeds and /feeds/service-areas, which ask every feed,
 * returned 500 for all feeds.
 */
describe("a feed whose first download failed", () => {
  let postgresContainer: StartedPostgreSqlContainer
  let redisContainer: StartedRedisContainer
  let fakeGtfs: Awaited<ReturnType<typeof setupFakeGtfsServer>>
  let app: INestApplication

  beforeAll(async () => {
    const db = await setupTestDatabase()
    postgresContainer = db.postgresContainer
    process.env.DATABASE_URL = db.connectionUrl.toString()

    redisContainer = await new RedisContainer("redis:7.2").start()
    process.env.REDIS_URL = redisContainer.getConnectionUrl()

    process.env.FEEDS_CONFIG = FEEDS_CONFIG
    delete process.env.PRE_IMPORT_HOOK
    delete process.env.POST_IMPORT_HOOK
    process.env.DISABLE_RATE_LIMITS = "true"

    fakeGtfs = await setupFakeGtfsServer()

    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile()

    app = moduleRef.createNestApplication()
    app.useWebSocketAdapter(new WsAdapter(app))
    await app.init()

    // The sync logs unreachablefeed's failure and carries on.
    await app.get(SyncCommand).run([], {})
  }, ms("2m"))

  afterAll(async () => {
    await app?.close()
    await Promise.all([
      postgresContainer?.stop(),
      redisContainer?.stop(),
      fakeGtfs && promisify(fakeGtfs.server.close).bind(fakeGtfs.server)(),
    ])
  })

  test("GET /feeds lists both feeds, the failed one with no sync time", async () => {
    const response = await request(app.getHttpServer())
      .get("/feeds")
      .expect("Content-Type", /json/)
      .expect(200)

    const byCode = Object.fromEntries(
      response.body.map((f: any) => [f.code, f]),
    )
    expect(Object.keys(byCode).sort()).toEqual(["testfeed", "unreachablefeed"])

    expect(new Date(byCode.testfeed.lastSyncedAt).getTime()).toBeGreaterThan(
      Date.now() - ms("5m"),
    )
    expect(byCode.testfeed.bounds).toEqual([
      -117.13316, 36.42529, -116.40094, 36.915684,
    ])

    expect(byCode.unreachablefeed.lastSyncedAt).toBeNull()
  })

  test("GET /feeds/service-areas still answers", async () => {
    const response = await request(app.getHttpServer())
      .get("/feeds/service-areas")
      .expect("Content-Type", /json/)
      .expect(200)

    expect(response.body.type).toBe("FeatureCollection")
    expect(response.body.features.length).toBeGreaterThan(0)
  })
})
