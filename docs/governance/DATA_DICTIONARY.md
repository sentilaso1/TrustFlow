# TrustFlow Data Dictionary — NYC TLC 2024 Trip Contract

This document is generated automatically from `contract/trip_contract.py`.
Do not edit manually; regenerate with `python -m contract`.

## Sensitivity Classification

| Level | Meaning |
| --- | --- |
| `public` | Non-identifying trip metrics, fares, surcharges, and operational flags. |
| `internal` | Quasi-identifying timestamps/locations, vendor/base identifiers, and surrogate keys. |
| `confidential` | Compensation fields such as raw `driver_pay` (not projected into curated tables). |

## Canonical Trip Schema

| Column | Spark SQL Type | Sensitivity | Yellow Mapping | HVFHV Mapping | Description |
| --- | --- | --- | --- | --- | --- |
| `service` | `STRING` | `public` | `'yellow'` | `'fhvhv'` | TLC service identifier ('yellow' or 'fhvhv'). |
| `pickup_ts` | `TIMESTAMP` | `internal` | `tpep_pickup_datetime` | `pickup_datetime` | UTC-normalised trip pickup timestamp (quasi-identifying spatiotemporal attribute). |
| `dropoff_ts` | `TIMESTAMP` | `internal` | `tpep_dropoff_datetime` | `dropoff_datetime` | UTC-normalised trip dropoff timestamp (quasi-identifying spatiotemporal attribute). |
| `pu_location_id` | `INT` | `internal` | `PULocationID` | `PULocationID` | Pickup TLC Taxi Zone ID (quasi-identifying location attribute). |
| `do_location_id` | `INT` | `internal` | `DOLocationID` | `DOLocationID` | Dropoff TLC Taxi Zone ID (quasi-identifying location attribute). |
| `trip_distance_mi` | `DOUBLE` | `public` | `trip_distance` | `trip_miles` | Trip distance measured in miles. |
| `fare_amount` | `DOUBLE` | `public` | `fare_amount` | `base_passenger_fare` | Base metered or passenger fare in USD. |
| `tip_amount` | `DOUBLE` | `public` | `tip_amount` | `tips` | Recorded tip amount in USD. |
| `total_amount` | `DOUBLE` | `public` | `total_amount` | `base_passenger_fare` + `tolls` + `bcf` + `sales_tax` + `congestion_surcharge` + `airport_fee` + `tips` | Total passenger charge in USD. |
| `passenger_count` | `INT` | `public` | `passenger_count` | `NULL` | Reported passenger count for yellow taxi trips; NULL for fhvhv. |
| `vendor_code` | `STRING` | `internal` | `VendorID` | `hvfhs_license_num` | VendorID cast to string for yellow; hvfhs_license_num for fhvhv. |
| `payment_type` | `INT` | `public` | `payment_type` | `NULL` | TLC payment type code for yellow taxi trips; NULL for fhvhv. |

## Surrogate and Pipeline Output Columns

| Column | Spark SQL Type | Sensitivity | Zone | Description |
| --- | --- | --- | --- | --- |
| `trip_key` | `STRING` | `internal` | `curated` (accepted), `quarantine` (rejected) | Deterministic SHA-256 hex digest over '|' -delimited service, pickup_ts, dropoff_ts, pu_location_id, do_location_id, vendor_code, fare_amount, total_amount added to accepted and quarantined records. |
| `pickup_date` | `DATE` | `internal` | `curated` (accepted) | Calendar date derived from pickup_ts used to partition curated Parquet output. |
| `rejection_rule` | `STRING` | `public` | `quarantine` (rejected) | First failing rule_id in declared precedence order attached to quarantined records. |

### Surrogate Key Specification (`trip_key`)

`trip_key` is computed with `sha2(concat_ws('|', ...), 256)` over the following canonical columns:

1. `service`
2. `pickup_ts`
3. `dropoff_ts`
4. `pu_location_id`
5. `do_location_id`
6. `vendor_code`
7. `fare_amount`
8. `total_amount`

## Source Schema — Yellow Taxi (`yellow`)

| # | Source Column | Spark SQL Type | Sensitivity | Description |
| --- | --- | --- | --- | --- |
| 1 | `VendorID` | `INT` | `internal` | TPEP technology provider code. |
| 2 | `tpep_pickup_datetime` | `TIMESTAMP` | `internal` | Date and time when the taximeter was engaged. |
| 3 | `tpep_dropoff_datetime` | `TIMESTAMP` | `internal` | Date and time when the taximeter was disengaged. |
| 4 | `passenger_count` | `BIGINT` | `public` | Driver-entered number of passengers in the vehicle. |
| 5 | `trip_distance` | `DOUBLE` | `public` | Elapsed trip distance in miles reported by the taximeter. |
| 6 | `RatecodeID` | `BIGINT` | `public` | Final rate code in effect at trip end. |
| 7 | `store_and_fwd_flag` | `STRING` | `public` | Whether the trip record was held in vehicle memory before forwarding (Y/N). |
| 8 | `PULocationID` | `INT` | `internal` | TLC Taxi Zone where the taximeter was engaged. |
| 9 | `DOLocationID` | `INT` | `internal` | TLC Taxi Zone where the taximeter was disengaged. |
| 10 | `payment_type` | `BIGINT` | `public` | Numeric code signifying how the passenger paid for the trip. |
| 11 | `fare_amount` | `DOUBLE` | `public` | Time-and-distance fare calculated by the meter in USD. |
| 12 | `extra` | `DOUBLE` | `public` | Miscellaneous extras and surcharges (rush hour and overnight). |
| 13 | `mta_tax` | `DOUBLE` | `public` | MTA tax automatically triggered by metered rate. |
| 14 | `tip_amount` | `DOUBLE` | `public` | Credit-card tip amount in USD. |
| 15 | `tolls_amount` | `DOUBLE` | `public` | Total amount of all tolls paid in trip. |
| 16 | `improvement_surcharge` | `DOUBLE` | `public` | Improvement surcharge assessed at flag drop. |
| 17 | `total_amount` | `DOUBLE` | `public` | Total amount charged to passengers in USD. |
| 18 | `congestion_surcharge` | `DOUBLE` | `public` | New York State congestion surcharge in USD. |
| 19 | `Airport_fee` | `DOUBLE` | `public` | Pickup fee at LaGuardia and JFK airports in USD. |

## Source Schema — High Volume For-Hire Vehicle (`fhvhv`)

| # | Source Column | Spark SQL Type | Sensitivity | Description |
| --- | --- | --- | --- | --- |
| 1 | `hvfhs_license_num` | `STRING` | `internal` | TLC license number of the High Volume For-Hire Vehicle business. |
| 2 | `dispatching_base_num` | `STRING` | `internal` | TLC base license code of the base that dispatched the trip. |
| 3 | `originating_base_num` | `STRING` | `internal` | TLC base license code of the base that received the original trip request. |
| 4 | `request_datetime` | `TIMESTAMP` | `internal` | Date and time when the passenger requested to be picked up. |
| 5 | `on_scene_datetime` | `TIMESTAMP` | `internal` | Date and time when the driver arrived at the pickup location. |
| 6 | `pickup_datetime` | `TIMESTAMP` | `internal` | Date and time of passenger pickup. |
| 7 | `dropoff_datetime` | `TIMESTAMP` | `internal` | Date and time of passenger dropoff. |
| 8 | `PULocationID` | `INT` | `internal` | TLC Taxi Zone where the trip began. |
| 9 | `DOLocationID` | `INT` | `internal` | TLC Taxi Zone where the trip ended. |
| 10 | `trip_miles` | `DOUBLE` | `public` | Total miles for passenger trip. |
| 11 | `trip_time` | `BIGINT` | `public` | Total time in seconds for passenger trip. |
| 12 | `base_passenger_fare` | `DOUBLE` | `public` | Base passenger fare before tolls, tips, and taxes. |
| 13 | `tolls` | `DOUBLE` | `public` | Total amount of all tolls paid in trip. |
| 14 | `bcf` | `DOUBLE` | `public` | Black Car Fund contribution collected in USD. |
| 15 | `sales_tax` | `DOUBLE` | `public` | New York State sales tax collected in USD. |
| 16 | `congestion_surcharge` | `DOUBLE` | `public` | New York State congestion surcharge in USD. |
| 17 | `airport_fee` | `DOUBLE` | `public` | Airport pickup or dropoff fee in USD. |
| 18 | `tips` | `DOUBLE` | `public` | Total amount of tips received from passenger. |
| 19 | `driver_pay` | `DOUBLE` | `confidential` | Total driver pay excluding tips and tolls (excluded from curated canonical projection). |
| 20 | `shared_request_flag` | `STRING` | `public` | Whether passenger agreed to a shared/pooled ride. |
| 21 | `shared_match_flag` | `STRING` | `public` | Whether passenger shared the vehicle with another passenger. |
| 22 | `access_a_ride_flag` | `STRING` | `public` | Whether trip was administered on behalf of MTA Access-A-Ride. |
| 23 | `wav_request_flag` | `STRING` | `public` | Whether passenger requested a wheelchair-accessible vehicle. |
| 24 | `wav_match_flag` | `STRING` | `public` | Whether trip occurred in a wheelchair-accessible vehicle. |

## Validation Rules (Evaluated in Precedence Order)

The first failing rule determines `rejection_rule` for quarantined records.

| Precedence | Rule ID | Kind | Canonical Column(s) | Constraint | Services | Description |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `pickup_ts_not_null` | `not_null` | `pickup_ts` | IS NOT NULL | `yellow`, `fhvhv` | Pickup timestamp must not be null. |
| 2 | `dropoff_ts_not_null` | `not_null` | `dropoff_ts` | IS NOT NULL | `yellow`, `fhvhv` | Dropoff timestamp must not be null. |
| 3 | `dropoff_after_pickup` | `ts_order` | `pickup_ts`, `dropoff_ts` | `dropoff_ts > pickup_ts` | `yellow`, `fhvhv` | Dropoff timestamp must be strictly after pickup timestamp. |
| 4 | `pickup_in_month` | `in_month` | `pickup_ts` | `YEAR(pickup_ts) = year AND MONTH(pickup_ts) = month` | `yellow`, `fhvhv` | Pickup timestamp must belong to the target file year and month. |
| 5 | `max_duration_24h` | `max_duration_hours` | `pickup_ts`, `dropoff_ts` | `<= 24h` | `yellow`, `fhvhv` | Trip duration must be at most 24 hours. |
| 6 | `pu_location_id_range` | `num_range` | `pu_location_id` | `[1, 265]` | `yellow`, `fhvhv` | Pickup location zone ID must be in 1..265. |
| 7 | `do_location_id_range` | `num_range` | `do_location_id` | `[1, 265]` | `yellow`, `fhvhv` | Dropoff location zone ID must be in 1..265. |
| 8 | `trip_distance_mi_range` | `num_range` | `trip_distance_mi` | `[0, 500]` | `yellow`, `fhvhv` | Trip distance in miles must be in 0..500. |
| 9 | `fare_amount_range` | `num_range` | `fare_amount` | `[0, 5000]` | `yellow`, `fhvhv` | Base fare amount must be in 0..5000 (negatives rejected). |
| 10 | `total_amount_non_negative` | `num_range` | `total_amount` | `[0, +inf]` | `yellow`, `fhvhv` | Total passenger amount must be >= 0. |
| 11 | `passenger_count_range` | `num_range` | `passenger_count` | `[0, 9]` (NULL allowed) | `yellow` | Passenger count must be in 0..9 when not null (yellow only). |
| 12 | `payment_type_in_set` | `in_set` | `payment_type` | `{0, 1, 2, 3, 4, 5, 6}` | `yellow` | Payment type must be one of {0, 1, 2, 3, 4, 5, 6} (yellow only). |
| 13 | `yellow_vendor_code_in_set` | `in_set` | `vendor_code` | `{'1', '2', '6', '7'}` | `yellow` | Yellow vendor code must be one of {'1', '2', '6', '7'}. |
| 14 | `fhvhv_vendor_code_in_set` | `in_set` | `vendor_code` | `{'HV0002', 'HV0003', 'HV0004', 'HV0005'}` | `fhvhv` | HVFHV license code must be one of {'HV0002', 'HV0003', 'HV0004', 'HV0005'}. |
| 15 | `duplicate_trip_key` | `unique_key` | `service`, `pickup_ts`, `dropoff_ts`, `pu_location_id`, `do_location_id`, `vendor_code`, `fare_amount`, `total_amount` | `UNIQUE(trip_key)` | `yellow`, `fhvhv` | Only the first row per trip_key is accepted; later duplicates are quarantined. |
