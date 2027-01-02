# cbers-2-stac

![CI](https://github.com/fredliporace/cbers-2-stac/actions/workflows/ci.yml/badge.svg?branch=master)

Create and keep up-to-date a [STAC](https://github.com/radiantearth/stac-spec) static catalog and API for [CBERS-2/2B/4/4A](https://registry.opendata.aws/cbers/) and [Amazonia-1](https://registry.opendata.aws/amazonia/) images on AWS.

# STAC version and extensions

Implements STAC version 1.0.0 and STAC-API version 1.0.0-beta.1.

# Live version

A live version of the stack is deployed to AWS and serve its contents in:

  * `arn:aws:s3:::br-eo-stac-1-0-0` S3 bucket with static STAC content, including its [root catalog](https://br-eo-stac-1-0-0.s3.amazonaws.com/catalog.json).
  * STAC API [endpoint](https://stac.scitekno.com.br/v100).
  * SNS topic for new scenes: `arn:aws:sns:us-west-2:769537946825:br-eo-stac-prod-stacitemtopic4BCE3141-Z8he7LYjqXFe`. This topic receive the complete STAC item for each ingested scene.

## Errors of the search endpoint

The body of an error is a JSON object with a message, `{"error": "..."}`. The status is:

  * `400`: the request is invalid, for instance malformed JSON, an invalid `bbox` or `datetime`, an unsupported query operator, or a query rejected by OpenSearch. The message has the reason. Do not repeat the request without changing it.
  * `503`: OpenSearch is unavailable, can't be reached, or did not answer in time. The same request may work later.
  * `500`: any other error. The message is generic, the traceback is in the log of the search lambda.

A search waits up to 25 seconds for OpenSearch before the status is `503`, see [Search timeouts](#search-timeouts).

Clients may also get a `502` or `504` from API Gateway, for instance when a request takes longer than 29 seconds.

## Searching by area

`POST /search` returns the items that intersect the GeoJSON geometry in `intersects`, for instance:

```bash
$ curl -X POST https://stac.scitekno.com.br/v100/search \
    -H "Content-Type: application/json" \
    -d '{"intersects": {"type": "Point", "coordinates": [-47.9, -15.8]}, "limit": 5}'
```

All GeoJSON geometry types are accepted. A GeoJSON Feature is also accepted, in which case its geometry is used. `GET /search` does not support `intersects`, use `bbox` instead.

## Searching by date

`datetime` selects the items by acquisition date, in both `GET /search` and `POST /search`:

  * `2026-11-01T00:00:00Z/2026-11-30T23:59:59Z`: between the two dates, inclusive.
  * `2026-11-01T00:00:00Z/..`: from the date on.
  * `../2026-11-30T23:59:59Z`: up to the date.
  * `2026-11-01T13:05:10Z`: only at that instant.

For instance:

```bash
$ curl "https://stac.scitekno.com.br/v100/search?collections=AMAZONIA1-WFI&datetime=2026-11-01T00:00:00Z/..&limit=5"
```

# Deployment to AWS

## Install

This step is already executed in devcontainer setup.

```bash
$ git clone git@github.com:fredliporace/cbers-2-stac.git
$ cd cbers-2-stac
$ pip install -e .[dev,test,deploy]
```

Some lambdas require extra pip packages to be installed in the lambda directory before deployment. To install these packages execute:

```bash
./pip-on-lambdas.sh
```

## CDK bootstrap

Deployment uses AWS CDK2.

Requirements:
* node: Use [nvm](https://heynode.com/tutorial/install-nodejs-locally-nvm/) to make sure a supported node is being used, tested with 18.0.0
* AWS credentials configured

To install and check AWS CDK (tested with CDK 2.1127.0):

This step is already executed in devcontainer setup.

```bash
$ npm install -g aws-cdk
$ cdk --version

$ cdk bootstrap # Deploys the CDK toolkit stack into an AWS environment

# in specific region
$ cdk bootstrap aws://${AWS_ACCOUNT_ID}/eu-central-1
```

## Configuration

Create a ```.env``` file in the project root directory and configure your application. You should use ```.env_example``` as a guide, this file contains the documentation for all parameters.

If `STAC_ENABLE_API` is set you should review the OpenSearch domain configuration, for which some parameters are hard-coded in `create_es_domain` in [stack/app.py](stack/app.py), see this [issue](https://github.com/fredliporace/cbers-2-stac/issues/61). The domain runs OpenSearch 2.19. Instance types must use the `.search` suffix, for instance `t3.small.search`.

The domain is created with in-place version upgrades enabled, so a change of engine version in `create_es_domain` upgrades the existing domain instead of replacing it. Upgrade one version hop per deploy, and take a manual snapshot before each hop. Lambdas and the API still use `es`/`elastic` in their resource names for compatibility.

After the configuration is completed check if CDK shows the configured stack:

```bash
$ cdk list
```

## Deployment

Deploy the stack, replacing `cbers2stac-dev` with your configured stack name:

```bash
$ cdk deploy cbers2stac-dev
```

The e-mail configured in `STACK_OPERATOR_EMAIL` receives execution alarms and while the first deploy is made it should receive a message requesting confirmation for the alarm topic subscription. Accept the request to receive the alarms.

If `STACK_ENABLE_API` is set, a canary checks the API search endpoint every hour. The same e-mail receives an `ALARM` message when the check fails and an `OK` message when it passes again. While the endpoint stays offline no further messages are sent. An `OK` message is also sent when the alarm is evaluated for the first time after its creation.

The API stage also writes access logs to CloudWatch, with the time, IP address, user agent, method, path, status and latency of each request. IP addresses are personal data, so these logs are kept for 90 days, set in `create_api_gateway` in [stack/app.py](stack/app.py). They are deleted with the stack.

The stack output shows the SNS topic for new scenes and the API endpoint, if configured:
```bash
 ✅  cbers2stac-prod

Outputs:
cbers2stac-prod.stacapiEndpointBED73CCA = https://....
cbers2stac-prod.stacitemtopicoutput = arn:aws:sns:us-east-1:...:...

```

## Static catalogs and collections

Empty static stac catalogs and collections are created when the stack is deployed. Note that when these files are updated and a new deploy is executed to an already populated stac bucket the [deployment may fail](https://github.com/fredliporace/cbers-2-stac/issues/88).

In order to overcome that you may set `STACK_DEPLOY_STATIC_CATALOG_STRUCTURE` to `false` in `.env` and manually copy the static files. From a prompt in the `stack/static_catalog_structure` dir:

```bash
$ aws s3 cp ./ s3://[REPLACE_WITH_STAC_BUCKET_NAME] --recursive
```

Replace `cbers-stac-1-0-0` with the given stac bucket name. The collections initially do not contain the links to the children, this is updated when a new scene is inserted at any level.

The recursive copy also replaces the existing collections with empty ones, without the links to the children. To add a mission to a populated bucket copy only the root `catalog.json` and the directory of the new mission. To add a camera to an existing mission copy only the `catalog.json` of the mission and the directory of the new camera.

A change in the definition of an existing collection, for instance in its providers, does not need a copy. After the deploy each `collection.json` is written again, with the links to the children, in the next update of the static catalogs that includes a new scene of its camera. To update it without a new scene send a message to `catalog_prefix_update_queue` with the prefix of the collection as the body, for instance `CBERS4/MUX`.

## Creating the OpenSearch index

If ```STACK_ENABLE_API``` is set in the configuration you should now create the OpenSearch index. This needs to be executed only once, right after the first deploy that enables the API. The index is created by the lambda ```create_elastic_index_lambda```, which may be executed from the AWS console or awscli. The function requires no parameters.

It is recommended to change the cluster configuration to disable the automatic creation of indices. AFAIK this can't be done through CDK options, you need to directly access the domain configuration endpoint, see [example](https://www.elastic.co/guide/en/elasticsearch/reference/current/docs-index_.html#index-creation).

## Populate the catalog

Once created the stack automatically listen to the SNS topics that publish new quicklooks. The stac item is automatically created as soon as the message is received.

### Reconciliation from INPE's original metadata

The lambda `populate_reconcile_queue_lambda` may be used to reconcile the STAC catalog with the original CBERS metadata catalog. This is typically used to populate a new STAC instance with data from the open datasets.

The lambda payload is a bucket name and a prefix, all directories under the prefix are queued. Each directory is then scanned separately by a distinct lambda instance, all XMLs are converted to static STAC documents and indexed again, if the API is configured.

Some examples are shown below.

To index all CBERS-4 MUX scenes with path 102 and row 83.
```json
{
  "bucket": "cbers-pds",
  "prefix": "CBERS4/MUX/102/083/"
}
```

To index all CBERS-4A MUX scenes:
```json
{
  "bucket": "cbers-pds",
  "prefix": "CBERS4A/MUX/"
}
```

To index all CBERS-4A MUX scenes with path 120:
```json
{
  "bucket": "cbers-pds",
  "prefix": "CBERS4A/MUX/120/"
}
```

To index all Amazonia-1 WFI scenes:
```json
{
    "bucket": "amazonia-pds",
    "prefix": "AMAZONIA1/WFI/"
}
```

To index all CBERS-2B CCD scenes with path 331:
```json
{
    "bucket": "brazil-eosats",
    "prefix": "CBERS2B/CCD/331/"
}
```

To index all CBERS-2B HRC scenes with path 177 and row 120:
```json
{
    "bucket": "brazil-eosats",
    "prefix": "CBERS2B/HRC/177/120/"
}
```

An item for a CBERS-2/2B scene is created only if all its bands, five for CCD and one for HRC, and the XML are in the scene directory.

The HRC divides each path and row into sub-scenes, identified by a letter (A to E) and a digit (1 to 5). They are part of the scene directory and of the item id, but there is no catalog level for them. For instance, the files of sub-scene `E`, `4` of path 177 and row 120 are in `CBERS2B/HRC/177/120/CBERS_2B_HRC_20090215_177_E_120_4_L2/`.

If a scene has both L2 and L4 in the bucket, only the L4 is served. When the L4 is processed, the L2 item is removed from the STAC bucket and from the index, and after that the L2 is skipped. For a scene that already has both items, reconcile its L4. The exception are the L4s with only half of the image, with `_LEFT_` or `_RIGHT_` in the names of the files: both levels are served for these scenes.

The indexed documents are immediately available through the STAC API. The static catalogs are updated every 30 minutes. To update the static catalogs before that you may execute the ```generate_catalog_levels_to_be_updated_lambda``` lambda.

### Reconciliation from STAC static catalog

The lambda ```reindex_stac_items_lambda``` may be used to reconcile the STAC API service with the static catalog. The lambda payload are the parameters to be passed to `list_objects_v2`, all STAC items under the prefix are queued and re-indexed. Some examples are shown below.

To index all CBERS-4 AWFI scenes with path 1 and row 27:
```json
{
  "prefix": "CBERS4/AWFI/001/"
}
```

## Operation

### SQS-Lambda and dead letter queues (DLQs)

The system makes extensive use of the SQS-lambda integration pattern. DLQs are defined to store messages representing failed jobs:

 * `reconcile_queue`: jobs representing the S3 prefixes that will be reconciled are queued here. Consumed by `consume_reconcile_queue_lambda`. Failed jobs are sent to `consume_reconcile_queue_dlq`.
 * `new_scenes_queue`: jobs representing a key for a scene to be converted to STAC and indexed. Consumed by `process_new_scene_lambda`. Failed jobs are sent to `process_new_scenes_queue_dlq`.
 * `insert_into_elasticsearch_queue`: jobs representing a STAC item. This queue subscribes to `stac_item_topic` and `reconcile_stac_item_topic`, receiving the STAC itemas as notifications. Consumed by `insert_into_elastic_lambda`. Failed jobs (for now) are sent to `dead_letter_queue`.

Failed lambda executions from other queues are sent to the general `dead_letter_queue`.

A tool is provided to move messages from SQS queues, this may be used to re-queue failed jobs:
```bash
cb2stac-redrive-sqs --src-url=https://... --dst-url=https://... --messages-no=100
```

The jobs may also be re-queued using the new `Start DLQ redrive` now available from the AWS console.

### Archive and catalog figures

`cb2stac-archive-stats` ([utils/archive_stats.py](utils/archive_stats.py)) prints the archive bucket's object count and total size and the number of STAC items. Both are read from CloudWatch, so it runs in seconds:

  * Archive: the S3 daily storage metrics `NumberOfObjects` and `BucketSizeBytes` (summed over all storage types) of `brazil-eosats` in `us-west-2`. S3 publishes them once a day, usually one or two days behind, and the report shows the date of the figures. They live in the account that owns the bucket (the AWS Open Data account), so pass a profile for it.
  * STAC: the `SearchableDocuments` metric of the stack's OpenSearch domain, read in the account that runs this stack. It counts every document in the domain, and the STAC index holds nearly all of them.

```bash
# Both figures, one profile per account
cb2stac-archive-stats --archive-profile opendata --stac-profile default

# Only one of them, as JSON
cb2stac-archive-stats --skip-archive --stac-profile default --json
cb2stac-archive-stats --skip-stac --archive-profile opendata
```

Without the package installed run `python utils/archive_stats.py` with the same arguments (needs `boto3`). Other options: `--archive-bucket`, `--archive-region`, `--stac-region` (all default to the live deployment) and `--stac-domain`, needed only when more than one domain name starts with `cbers2stac`. The credentials need `cloudwatch:GetMetricStatistics` and `cloudwatch:ListMetrics` in the archive account, and those plus `es:ListDomainNames` and `sts:GetCallerIdentity` in the stack account.

### API usage and errors

`cb2stac-api-usage` ([utils/api_usage.py](utils/api_usage.py)) reports the requests received by the STAC API, where they come from and the errors they get. It only reads CloudWatch metrics and logs, and writes one HTML file that opens without a server. It takes about half a minute for the default period of 30 days.

```bash
# Last 30 days, written to api-usage.html
cb2stac-api-usage --profile default

# One week that ends at a given UTC time
cb2stac-api-usage --days 7 --end 2026-12-20T00:00 --output week.html

# All the figures as JSON, no HTML file
cb2stac-api-usage --json
```

Without the package installed run `python utils/api_usage.py` with the same arguments (needs `boto3`). Other options: `--region` and `--stack` (both default to the live deployment) and `--skip-networks`.

When reading the report, note that:

  * Requests that match no path or method of the API, such as `/collections`, are counted by the API Gateway metrics but not logged. The report shows them as `rejected`.
  * The canary is identified by its path: it calls the API's own URL, which has no base path, while the other callers use the custom domain.
  * The callers of `/search` and the rejected paths are only known if the API stage has access logs. Without them the origin covers just the landing page.
  * IP addresses are matched on the local machine against the public list of networks from [IPtoASN](https://iptoasn.com/), which is downloaded in each run, and are not included in the report. `--skip-networks` avoids the download.
  * The errors of the search endpoint include the invalid requests, which are the groups `InvalidRequestError` and `RequestError`. The other groups are server errors, see [Errors of the search endpoint](#errors-of-the-search-endpoint). Before [issue 123](https://github.com/fredliporace/cbers-2-stac/issues/123) was fixed all of them returned status 400, so the 4xx figures of older periods include server errors.

The credentials need `cloudformation:ListStackResources`, `apigateway:GET`, `logs:StartQuery`, `logs:GetQueryResults` and `cloudwatch:GetMetricData`. Logs Insights charges for the data it scans, which includes the API Gateway execution logs since the API was created.

### Search performance

The index holds only the searchable fields of each item. The search lambda reads the complete items of the page from the STAC bucket, `S3_READ_THREADS` at a time ([es.py](cbers2stac/elasticsearch/es.py)), so the duration of a search grows with the number of items it returns.

Lambda assigns CPU in proportion to the memory, and these reads need CPU more than memory. The search lambda is created with 1024 MB for this reason, set in `create_api_lambdas` in [stack/app.py](stack/app.py). With the default 128 MB the reads take several seconds for a page with 100 items, in parallel or not.

`cb2stac-api-usage` reports the search duration by number of items returned. Use it to compare the durations before and after a change.

### Search timeouts

OpenSearch may stop answering for 20 to 30 seconds, for instance when many searches arrive together. `SEARCH_CLIENT_OPTIONS` in [es.py](cbers2stac/elasticsearch/es.py) limits how long the search lambda waits: 3 seconds to connect and 25 seconds for the answer.

API Gateway waits 29 seconds for the lambda. The lambda must stop waiting before that, with time left to start and to read the items, otherwise the caller gets a `504` from API Gateway instead of the `503` from the lambda. Consider this before changing the limits.

A search is not made again after a timeout, since a second wait would not fit in the 29 seconds. It is made once more when the connection fails, or when OpenSearch returns status 502, 503 or 504.

The limits are only for the searches, the lambdas that create the index and insert items have their own.

Each search without an answer is a line with `[status:N/A` in the log of the search lambda. `cb2stac-api-usage` counts them in the failed calls from the search lambda to OpenSearch.

### Recovering from OpenSearch cluster failures

#### Restore from a domain snapshot

See [AWS documentation](https://docs.aws.amazon.com/opensearch-service/latest/developerguide/managedomains-snapshots.html#managedomains-snapshot-restore).

#### Re-ingest items from backup queue

The system keeps `backup_insert_into_elasticsearch_queue` with the STAC items ingested in the last days, see `STACK_BACKUP_QUEUE_RETENTION_DAYS` configuration parameter. The items may be re-ingested after a restore to make sure that the archive includes the items processed between the restored backup date and the failure.

Use `cb2stac-redrive-sqs` (or `Start DLQ redrive` from AWS console) to transfer messages from DLQ to `insert_into_elasticsearch_queue`.

# Development

## Git hooks

This repo is set to use `pre-commit` to run *isort*, *pylint*, *pydocstring*, *black* ("uncompromising Python code formatter") and mypy when committing new code.

This step is executed in the devcontainer initialization.

```bash
$ pre-commit install
```

## Testing

Requires localstack up to execute tests:

Check before if `/tmp/localstack/es_backup` directory exists, this is required to start the ES service.

```bash
$ cd test && docker compose up # Starts localstack
$ pytest
```

## Check CI integration testing before pushing

[act](https://github.com/nektos/act) may be used to test github actions locally. At the project's root directory:

Infrastructure is installed by devcontainer.json and Dockerfile.

When running act select the "Medium" image.

```bash
$ act --env-file < /dev/null -j tests
$ act --env-filr < /dev/null -r -j tests # To keep docker container's state
```

The `env-file` option is used to make sure that the `.env` file is used only for CDK and not docker.

# References

The mechanism to include new items into the archive as soon as they are ingested is described in [this AWS blog post](https://aws.amazon.com/blogs/publicsector/keeping-a-spatiotemporal-asset-catalog-stac-up-to-date-with-sns-sqs/).

# Acknowledgments

[Radiant Earth Foundation](https://www.radiant.earth/) supported the migration to STAC 1.0.0 final.
