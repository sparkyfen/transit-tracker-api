import Redis from "ioredis"
import { MetricService } from "nestjs-otel"
import { FeedService } from "src/modules/feed/feed.service"
import { ScheduleMetricsService } from "src/schedule/schedule-metrics.service"
import { ScheduleOptions } from "src/schedule/schedule.service"
import { mock } from "vitest-mock-extended"

/**
 * Active subscriptions are shared through Redis so every instance can count
 * them. walkingFrom is the subscriber's own position, usually their home, and
 * the counts don't need it, so it must not be written there.
 */
describe("ScheduleMetricsService", () => {
  function setup() {
    const metricService = mock<MetricService>()
    metricService.getObservableGauge.mockReturnValue({
      addCallback: vi.fn(),
    } as any)

    const pipeline = {
      hset: vi.fn(),
      hdel: vi.fn(),
      expire: vi.fn(),
      exec: vi.fn().mockResolvedValue([]),
    }
    const redis = mock<Redis>()
    redis.pipeline.mockReturnValue(pipeline as any)

    const service = new ScheduleMetricsService(
      mock<FeedService>(),
      metricService,
      redis,
    )

    return { service, pipeline }
  }

  it("leaves the subscriber's location out of what it shares in Redis", () => {
    const { service, pipeline } = setup()
    const subscription: ScheduleOptions = {
      feedCode: "st",
      routes: [{ routeId: "st:100479", stopId: "st:1_8494", offset: 0 }],
      limit: 3,
      walkingFrom: { lat: 47.6097, lon: -122.3331 },
      walkSpeedMs: 1.4,
    }

    service.add(subscription)

    expect(pipeline.hset).toHaveBeenCalledOnce()
    const stored = JSON.parse(pipeline.hset.mock.calls[0]![2])
    expect(stored).not.toHaveProperty("walkingFrom")
    expect(stored).toMatchObject({
      feedCode: "st",
      routes: subscription.routes,
      limit: 3,
    })
  })

  it("still removes a subscription that had a location", () => {
    const { service, pipeline } = setup()
    const subscription: ScheduleOptions = {
      feedCode: "st",
      routes: [{ routeId: "st:100479", stopId: "st:1_8494", offset: 0 }],
      limit: 3,
      walkingFrom: { lat: 47.6097, lon: -122.3331 },
    }

    service.add(subscription)
    service.remove(subscription)

    const handle = pipeline.hset.mock.calls[0]![1]
    expect(pipeline.hdel).toHaveBeenCalledWith(expect.any(String), handle)
  })
})
