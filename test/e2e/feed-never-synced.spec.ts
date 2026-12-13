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

const FEEDS_CONFIG = `
feeds:
  testfeed:
    name: Test Feed
    gtfs:
      static:
        url: http://127.0.0.1:3123/feeds/gtfs-feed.zip
        headers:
          Authorization: fake-auth
  neversyncedfeed:
    name: Never Synced Feed
    gtfs:
      static:
        url: http://127.0.0.1:3123/feeds/gtfs-feed.zip
        headers:
          Authorization: fake-auth
`

/**
 * A GTFS feed got its per-feed tables only when a sync of it ran. A feed
 * added to the config was queried before its first sync, and GET /feeds and
 * /feeds/service-areas, which ask every feed, returned 500 for all feeds.
 */
describe("a feed that has never synced", () => {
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

    // Only testfeed syncs; neversyncedfeed is never attempted.
    await app.get(SyncCommand).run([], { feedCodes: ["testfeed"] })
  }, ms("2m"))

  afterAll(async () => {
    await app?.close()
    await Promise.all([
      postgresContainer?.stop(),
      redisContainer?.stop(),
      fakeGtfs && promisify(fakeGtfs.server.close).bind(fakeGtfs.server)(),
    ])
  })

  test("GET /feeds lists both feeds, the unsynced one with no sync time", async () => {
    const response = await request(app.getHttpServer())
      .get("/feeds")
      .expect("Content-Type", /json/)
      .expect(200)

    const byCode = Object.fromEntries(
      response.body.map((f: any) => [f.code, f]),
    )
    expect(Object.keys(byCode).sort()).toEqual(["neversyncedfeed", "testfeed"])

    expect(new Date(byCode.testfeed.lastSyncedAt).getTime()).toBeGreaterThan(
      Date.now() - ms("5m"),
    )
    expect(byCode.neversyncedfeed.lastSyncedAt).toBeNull()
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
