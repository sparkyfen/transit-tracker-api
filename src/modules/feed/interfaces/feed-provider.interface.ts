import { BBox } from "geojson"
import { DeepReadonly } from "ts-essentials"

export interface RouteAtStop {
  routeId: string
  stopId: string
}

export interface TripStop {
  tripId: string
  stopId: string
  routeId: string
  routeName: string
  routeColor: string | null
  stopName: string
  headsign: string
  directionId: string | null
  arrivalTime: Date
  departureTime: Date
  vehicle: string | null
  isRealtime: boolean
  remainingTrips?: number // Number of trips remaining after this one for the same route/stop today
  tripsRemainingToday?: number // Trips remaining for the rest of the GTFS service day for the same route/stop. Set by GTFS-static providers; undefined when only realtime data is available.
  delaySeconds?: number // Seconds the realtime prediction differs from the static schedule. Positive = late, negative = early. Undefined when no realtime data is available.
}

export interface Stop {
  stopId: string
  stopCode: string | null
  name: string
  lat: number
  lon: number
}

export interface StopRoute {
  routeId: string
  name: string
  color: string | null
  headsigns: readonly string[]
}

export interface FeedContext<TConfig = unknown> {
  feedCode: string
  config: TConfig
}

export interface SyncOptions {
  force?: boolean
}

export interface FeedProvider {
  /**
   * Runs once at startup, before the feed is queried. Prepares what queries
   * need even if the feed has never synced, such as its storage.
   */
  initialize?(): Promise<void>

  /** Resolves true when the sync replaced the feed's data. */
  sync?(opts?: SyncOptions): Promise<boolean | void>
  getLastSync?(): Promise<Date | null>
  getMetadata?(): Promise<Record<string, any>>

  healthCheck(): Promise<void>

  getUpcomingTripsForRoutesAtStops(routes: RouteAtStop[]): Promise<TripStop[]>

  listStops?(): Promise<ReadonlyArray<DeepReadonly<Stop>>>

  /** @throws {StopNotFoundError} When no stop with that ID exists in the feed. */
  getStop(stopId: string): Promise<DeepReadonly<Stop>>
  getRoutesForStop(
    stopId: string,
  ): Promise<ReadonlyArray<DeepReadonly<StopRoute>>>
  getStopsInArea(bbox: BBox): Promise<ReadonlyArray<DeepReadonly<Stop>>>

  getAgencyBounds?(): Promise<DeepReadonly<BBox>>
}
