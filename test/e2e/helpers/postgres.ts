import { PostgreSqlContainer } from "@testcontainers/postgresql"
import { exec } from "child_process"

async function runCmd(
  command: string,
  env: Record<string, string>,
): Promise<{
  stdout: string
  stderr: string
}> {
  return new Promise((resolve, reject) => {
    exec(
      command,
      { env: { ...process.env, ...env } },
      (error, stdout, stderr) => {
        if (error) {
          reject(error)
        }

        resolve({
          stdout,
          stderr,
        })
      },
    )
  })
}

export async function setupTestDatabase(
  options: {
    // Runs against the server's `postgres` database before the migrations,
    // for tests that need cluster state (such as roles) to exist up front.
    beforeMigrate?: (adminUrl: URL) => Promise<void>
  } = {},
) {
  const postgresContainer = await new PostgreSqlContainer(
    "postgres:13.3-alpine",
  )
    .withDatabase("postgres")
    .withUsername("postgres")
    .withPassword("postgres")
    .start()

  if (options.beforeMigrate) {
    const adminUrl = new URL(postgresContainer.getConnectionUri())
    adminUrl.searchParams.set("sslmode", "disable")
    await options.beforeMigrate(adminUrl)
  }

  const connectionUrl = new URL(postgresContainer.getConnectionUri())
  connectionUrl.pathname = "/gtfs"
  connectionUrl.searchParams.set("sslmode", "disable")

  await runCmd(`pnpm gtfs:db:migrate`, {
    DATABASE_URL: connectionUrl.toString(),
  })

  return {
    connectionUrl,
    postgresContainer,
  }
}
