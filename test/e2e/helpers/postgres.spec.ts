import { Client } from "pg"
import { setupTestDatabase } from "./postgres"

describe("setupTestDatabase", () => {
  it("stops the container when setup fails", async () => {
    let adminUrl: URL | undefined

    await expect(
      setupTestDatabase({
        beforeMigrate: async (url) => {
          adminUrl = url
          throw new Error("setup failed")
        },
      }),
    ).rejects.toThrow("setup failed")

    // The caller never got the container, so only the helper can stop it.
    // If it's still running, this connection succeeds.
    const client = new Client({
      connectionString: adminUrl!.toString(),
      connectionTimeoutMillis: 5_000,
    })
    await expect(client.connect()).rejects.toThrow()
  }, 120_000)
})
