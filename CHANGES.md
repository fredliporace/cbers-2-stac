# Release notes

## Unreleased

* The processor in the providers of all collections is `scitekno`, https://scitekno.com.br, instead of AMS Kepler. The items do not have the providers and are not changed (https://github.com/fredliporace/cbers-2-stac/issues/132)
* Only the L4 item is served when a scene has both L2 and L4, unless the L4 has only the left or the right half of the image. The search ignores the indexed items that are not in the STAC bucket, instead of returning an error (https://github.com/fredliporace/cbers-2-stac/issues/139)
* STAC items are created for scenes with the center south of 80°S or north of 84°N, with the UTM zone from the origin longitude in INPE's metadata (https://github.com/fredliporace/cbers-2-stac/issues/134)
* Support for CBERS-2B HRC scenes, with the new collection `CBERS2B-HRC` (https://github.com/fredliporace/cbers-2-stac/issues/133)
* Support for CBERS-2 and CBERS-2B CCD scenes, with the new collections `CBERS2-CCD` and `CBERS2B-CCD`
* STAC API search accepts open intervals in `datetime`, such as `2026-11-01T00:00:00Z/..`, and a single date-time returns only the items at that instant instead of all the later ones (https://github.com/fredliporace/cbers-2-stac/issues/122)
* API Gateway access logs, kept for 90 days, record the IP address, user agent, path and status of each STAC API request (https://github.com/fredliporace/cbers-2-stac/issues/118)
* `cb2stac-api-usage` writes an HTML report of the STAC API requests, their origin and their errors from CloudWatch metrics and logs (https://github.com/fredliporace/cbers-2-stac/issues/118)
* The canary alarm also sends a notification when the STAC API search endpoint comes back online (https://github.com/fredliporace/cbers-2-stac/issues/104)
* STAC API search returns status 400 only for invalid requests. It returns 503 when OpenSearch is unavailable and 500, with a generic message, for the other errors. All of them returned 400 before, so clients that depend on it need to be changed (https://github.com/fredliporace/cbers-2-stac/issues/123)
* `cb2stac-archive-stats` prints the archive bucket's object count and size and the STAC item count from CloudWatch metrics; `utils` is now a package so the `cb2stac-*` commands install
* Search domain upgraded in place from Elasticsearch 7.7 to OpenSearch 2.19 (via 1.3); lambdas use `opensearch-py`, `python-dateutil` pinned in the search lambda bundle, and `setup.py` reads the lambda requirements
* Support for Amazonia-1
* Development environment update to localstack V1.
* `constraints.txt` included
* Release step removed from CI, skip CI for .md files
* Vault directory removed
* Canary to check STAC API search endpoint (https://github.com/fredliporace/cbers-2-stac/issues/83)
* Better check for errors in bulk ES operations (https://github.com/fredliporace/cbers-2-stac/issues/74)
* Enabling API GW log at INFO level (https://github.com/fredliporace/cbers-2-stac/issues/72)
* Fixing codecov report (https://github.com/fredliporace/cbers-2-stac/issues/75)
* Deleting some resources that were kept after stack creation (https://github.com/fredliporace/cbers-2-stac/issues/67)
* Alternative to update static catalogs and collections in populated buckets (https://github.com/fredliporace/cbers-2-stac/issues/88)
* Queue to hold corrupted/inexistent XML files (https://github.com/fredliporace/cbers-2-stac/issues/89)
* Ignoring `s3:TestEvent` events (https://github.com/fredliporace/cbers-2-stac/issues/45)
* Tests with CBERS-4A WFI (https://github.com/fredliporace/cbers-2-stac/issues/92)
* Checking _LEFT and _RIGHT xml files for CBERS-4A WFI (https://github.com/fredliporace/cbers-2-stac/issues/94)
* STAC API search accepts a plain GeoJSON geometry in `intersects`, as defined in the API document. A GeoJSON Feature is still accepted (https://github.com/fredliporace/cbers-2-stac/issues/116)
* STAC API search reads the items of a page from S3 in parallel, and its lambda has 1024 MB of memory instead of 128 MB, so searches that return many items are faster (https://github.com/fredliporace/cbers-2-stac/issues/121)
* STAC API search waits up to 25 seconds for OpenSearch and then returns 503, instead of waiting until API Gateway returns 504 (https://github.com/fredliporace/cbers-2-stac/issues/128)

## 1.0.0 (2021-06-09)

* First release with STAC 1.0.0 support
