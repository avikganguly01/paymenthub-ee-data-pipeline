# Zeebe operations Microservice

This microservice is responsible for fetching, modifying and starting Zeebe's operations.

## Ports

| Port | What it serves |
|---|---|
| 5000 | the operations API below (`server.port`) |
| 8080 | the Spring Boot actuator, such as `/actuator/health` (`management.server.port`) |

## Endpoints

| Method and path | What it does |
|---|---|
| `POST /zeebe/upload` | Deploys the first file of a multipart request. A file with `DFSPID` in its name is deployed once for each tenant. Largest file: 20 MB. |
| `POST /channel/workflow/{bpmnProcessId}` | Starts the latest version of a process. The body, a JSON object, becomes its variables. |
| `PUT /channel/workflow` | Cancels the instances in `{"processId":[...]}`. |
| `POST /channel/workflow/cancel` | Cancels up to 10 instances with at least `retries` retries. `state` must be sent but is not used. |
| `POST /channel/workflow/cancelbyvalue` | Searches for a variable's `key` and `value` and cancels the process definition keys it finds, as if they were instance keys. |
| `POST /channel/workflow/{key}/cancel` | Cancels one instance. |
| `POST /channel/workflow/resolve` | Sets variables, then resolves an incident. Body below. |
| `POST /channel/job/resolve` | Sets variables and job retries, then resolves an incident. Body below. |
| `POST /channel/transaction/{transactionId}/resolve` | Publishes the `operator-manual-recovery` message with the body as its variables. |
| `GET /channel/process` | Process definition keys by BPMN process ID. |
| `GET /channel/process/{key}` | Current state and variables. The one number is used as a process instance key for the variables and as a process definition key for the state. Answers 404 if they cannot be read. |
| `GET /channel/process/{key}/task` | Tasks already executed, by process definition key. A final slash is allowed. |
| `GET /channel/process/variable/{key}` | Variables of a process instance. |
| `GET /es/health` | Whether Elasticsearch can be reached. Answers 200 either way. |

The body of the two incident endpoints:

```json
{
  "incident": { "elementInstanceKey": 1, "jobKey": 2, "newRetries": 3, "key": 4 },
  "variables": { "name": "value" }
}
```

`elementInstanceKey` is where the variables are set and `key` is the incident. Only `/channel/job/resolve` uses `jobKey`
and `newRetries`.

Request bodies are read as JSON whatever their `Content-Type` is, so `curl -d` works.

Paths are exact. Apart from `/channel/process/{key}/task`, a path with a final slash or in other letter case is not found.

Errors answer 500; the reason is in the log. For a body that cannot be read, the log has the type of the error and
where it happened, but not its text, which can repeat what was sent.

An unknown path answers 404, a wrong method 405 and a file over 20 MB 413.

## Upgrading from the Apache Camel version

Uploaded files are now deployed exactly as received. Before, a line break was added to the end of each file without
`DFSPID` in its name. So each such workflow gets one new version on its first upload after the upgrade.
