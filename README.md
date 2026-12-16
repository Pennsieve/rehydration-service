# rehydration-service

A serverless service responsible for recreating a previous version of a published dataset for download.

## Running tests

You will need Docker installed.

To run tests locally, run `make test`

To run or debug individual tests in your IDE:

* run `make local-services` to start the required service containers (`minio` and `dynamodb-local`)
* Use your IDE to create a run configuration that will set the environment variables found in `test-common.env`
  and `test-local.env`. (In IntelliJ you can create a configuration template for the project so that you only need
  to do this once.)
* run or debug the test

You can also run the tests in a Docker container by running `make test-ci`. This is what will be run by Jenkins.

Both `make test` and `make test-ci` run the script `run-tests.sh` to run tests. If you add a new module to this repo
you will need to update this script so that the tests are run automatically.

## Emails

Rehydration emails (`rehydration-complete`, `rehydration-failed`) are sent through the Pennsieve
email-service: both the Lambda and the Fargate task enqueue a request on the email-service SQS queue
(`EMAIL_SERVICE_QUEUE_URL`), and the email-service renders and delivers it. The templates are owned by the
[email-templates](https://github.com/Pennsieve/email-templates) repo; to change an email, change it there.

Each request carries the rehydration request id as the email-service dedupe id, so a user who re-requests an
already-completed rehydration still gets an email.

## Go Version
1.27.2
