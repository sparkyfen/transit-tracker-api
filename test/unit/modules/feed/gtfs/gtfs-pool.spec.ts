import { Logger } from "@nestjs/common"
import { EventEmitter } from "node:events"
import { Pool } from "pg"
import { createGtfsPool } from "src/modules/feed/modules/gtfs/gtfs.module"

describe("createGtfsPool", () => {
  let pool: Pool

  beforeEach(() => {
    // Nothing connects in these tests, so the address doesn't matter.
    pool = createGtfsPool("postgres://127.0.0.1:1/gtfs")
  })

  afterEach(async () => {
    vi.restoreAllMocks()
    await pool.end()
  })

  // pg-pool removes its own error listener from a client while it's checked
  // out, so a connection that dies mid-query must still have one, or the
  // 'error' event crashes the process.
  it("reports an error on a connection instead of crashing", () => {
    const warn = vi.spyOn(Logger.prototype, "warn").mockImplementation(() => {})
    const client = new EventEmitter()
    pool.emit("connect", client)

    expect(() =>
      client.emit("error", new Error("terminating connection")),
    ).not.toThrow()
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining("terminating connection"),
    )
  })
})
