// Sends a visitor who opens an old section link to the page the section moved to.
// The redirects plugin works per page and cannot see a hash, so a link such as
// user-guide/resources/#breakdowns would stay on the page that no longer holds it.
// The script acts only when the hash names no element on the page.
(function () {
  var MOVED = {
    "user-guide/model-parts/values-and-records/": {
      "give-a-record-its-own-key": "user-guide/model-parts/values-and-records/#record-keys",
      "hand-a-value-to-later-tasks": "user-guide/model-parts/values-and-records/#pass-a-value-to-later-tasks",
      "what-the-records-look-like": "user-guide/model-parts/values-and-records/#record-format"
    },
    "user-guide/model-parts/start-entities/": {
      "choose-what-you-need": "user-guide/model-parts/start-entities/#ways-to-start-entities"
    },
    "user-guide/model-parts/log-sources/": {
      "orders-with-items-vans-with-orders": "user-guide/model-parts/log-sources/#object-centric-logs"
    },
    "simpy/coming-from-simpy/": {
      "what-desflow-changes": "simpy/coming-from-simpy/#differences-from-simpy",
      "what-it-costs": "simpy/coming-from-simpy/#performance"
    },
    "reference/records-and-telemetry/": {
      "what-each-sink-writes": "reference/records-and-telemetry/#format-by-sink",
      "what-stays-the-same": "reference/records-and-telemetry/#compatibility"
    },
    "reference/python-rules/": {
      "what-the-builder-refuses": "reference/python-rules/#refused-arguments"
    },
    "reference/expressions/": {
      "what-is-refused": "reference/expressions/#refused-expressions"
    },
    "reference/blueprint-rules/": {
      "how-a-file-is-read": "reference/blueprint-rules/#order-of-processing",
      "your-own-environment": "reference/blueprint-rules/#custom-environment"
    },
    "integrations/dagster/": {
      "materialize-it-once": "integrations/dagster/#materialize-the-asset"
    },
    "integrations/prefect/": {
      "run-it-every-night": "integrations/prefect/#schedule-the-flow"
    },
    "integrations/": {
      "one-shop-for-every-orchestrator": "integrations/#example-model",
      "figures-each-page-reads": "integrations/#output-figures",
      "a-study-that-can-fail": "integrations/#study-with-a-check"
    },
    "how-to/tools/set-up-your-editor/": {
      "what-the-editor-cannot-check": "how-to/tools/set-up-your-editor/#limits-of-the-editor"
    },
    "how-to/records-and-kafka/write-a-connector/": {
      "use-them": "how-to/records-and-kafka/write-a-connector/#use-the-connectors"
    },
    "how-to/modelling/share-by-weight/": {
      "use-it": "how-to/modelling/share-by-weight/#use-the-resource",
      "order-the-waiting-line": "how-to/modelling/share-by-weight/#order-the-queue-by-finish-tags"
    },
    "how-to/modelling/time-varying-arrivals/": {
      "know-what-a-step-reaches": "how-to/modelling/time-varying-arrivals/#effect-of-a-step",
      "give-the-shop-opening-hours": "how-to/modelling/time-varying-arrivals/#set-the-opening-hours"
    },
    "how-to/modelling/serve-entities-together/": {
      "know-what-happens-to-a-member": "how-to/modelling/serve-entities-together/#state-of-a-batch-member"
    },
    "how-to/analysis/fit-a-distribution/": {
      "fit-it": "how-to/analysis/fit-a-distribution/#fit-the-column",
      "load-it": "how-to/analysis/fit-a-distribution/#load-the-fit",
      "when-nothing-fits": "how-to/analysis/fit-a-distribution/#no-good-fit"
    },
    "how-to/analysis/how-many-people/": {
      "work-it-out-on-paper": "how-to/analysis/how-many-people/#calculate-the-load",
      "try-two-three-and-four": "how-to/analysis/how-many-people/#compare-two-three-and-four-workers",
      "read-the-answer": "how-to/analysis/how-many-people/#read-the-report"
    },
    "how-to/analysis/build-from-a-log/": {
      "let-the-log-choose-the-settings": "how-to/analysis/build-from-a-log/#tune-the-settings",
      "ask-a-question": "how-to/analysis/build-from-a-log/#change-the-capacity",
      "ask-about-a-shop-that-closes": "how-to/analysis/build-from-a-log/#model-opening-hours"
    },
    "cli/run/": {
      "look-at-the-first-events": "cli/run/#preview-the-first-events"
    },
    "cli/explain/": {
      "aim-for-another-load": "cli/explain/#target-utilisation",
      "compare-with-real-runs": "cli/explain/#verify-with-runs"
    },
    "cli/discover/": {
      "change-what-it-does": "cli/discover/#discovery-settings",
      "let-the-log-choose-the-settings": "cli/discover/#tune-the-settings",
      "logs-with-several-kinds-of-object": "cli/discover/#object-centric-logs"
    },
    "cli/dist/": {
      "go-the-other-way": "cli/dist/#convert-back-to-moments"
    },
    "ai/mcp-server/": {
      "tools-that-write-nothing": "ai/mcp-server/#read-only-tools",
      "tools-that-write": "ai/mcp-server/#tools-that-write-files"
    },
    "ai/write-tests/": {
      "ask": "ai/write-tests/#prompt",
      "check-the-reply": "ai/write-tests/#review-the-result",
      "what-the-assistant-does": "ai/write-tests/#steps-of-the-assistant"
    },
    "ai/write-another-form/": {
      "ask": "ai/write-another-form/#prompt",
      "check-the-reply": "ai/write-another-form/#review-the-result",
      "what-the-assistant-does": "ai/write-another-form/#steps-of-the-assistant"
    },
    "ai/run-a-study/": {
      "ask": "ai/run-a-study/#prompt",
      "check-the-reply": "ai/run-a-study/#review-the-result",
      "what-the-assistant-does": "ai/run-a-study/#steps-of-the-assistant"
    },
    "ai/port-a-simpy-program/": {
      "ask": "ai/port-a-simpy-program/#prompt",
      "check-the-reply": "ai/port-a-simpy-program/#review-the-result",
      "what-the-assistant-does": "ai/port-a-simpy-program/#steps-of-the-assistant"
    },
    "ai/fit-a-distribution/": {
      "ask": "ai/fit-a-distribution/#prompt",
      "check-the-reply": "ai/fit-a-distribution/#review-the-result",
      "what-the-assistant-does": "ai/fit-a-distribution/#steps-of-the-assistant"
    },
    "ai/draft-a-model/": {
      "ask": "ai/draft-a-model/#prompt",
      "check-the-reply": "ai/draft-a-model/#review-the-result"
    },
    "user-guide/time-and-pacing/open-work/": {
      "ask-more-than-once": "user-guide/time-and-pacing/open-work/#several-start-states",
      "what-is-not-possible": "user-guide/time-and-pacing/open-work/#limits"
    },
    "user-guide/time-and-pacing/drive-a-run/": {
      "what-run-does": "user-guide/time-and-pacing/drive-a-run/#steps-of-run",
      "look-and-change-while-it-stands-still": "user-guide/time-and-pacing/drive-a-run/#read-and-change-between-segments",
      "inside-a-service": "user-guide/time-and-pacing/drive-a-run/#run-inside-a-web-service",
      "see-every-step-in-the-records": "user-guide/time-and-pacing/drive-a-run/#trace-every-event"
    },
    "user-guide/tasks-and-processes/actions-on-events/": {
      "do-something-when-a-task-ends": "user-guide/tasks-and-processes/actions-on-events/#actions-at-the-end-of-a-task",
      "do-something-when-a-signal-fires": "user-guide/tasks-and-processes/actions-on-events/#actions-of-a-signal",
      "stop-other-work": "user-guide/tasks-and-processes/actions-on-events/#interrupt-tasks",
      "be-told-when-a-flow-ends": "user-guide/tasks-and-processes/actions-on-events/#end-of-a-flow"
    },
    "user-guide/results/what-statistics-count/": {
      "which-orders-are-in-the-number": "user-guide/results/what-statistics-count/#entities-in-a-statistic"
    },
    "user-guide/results/search-and-calibrate/": {
      "how-sure-is-the-answer": "user-guide/results/search-and-calibrate/#uncertainty-of-the-result"
    },
    "user-guide/results/": {
      "find-your-page": "user-guide/results/#pages"
    },
    "user-guide/results/how-explain-works/": {
      "what-the-formulas-cover": "user-guide/results/how-explain-works/#formulas",
      "what-verify-compares": "user-guide/results/how-explain-works/#verification"
    },
    "user-guide/model-parts/how-discovery-works/": {
      "people-who-differ": "user-guide/model-parts/how-discovery-works/#differences-between-workers",
      "what-a-log-cannot-tell": "user-guide/model-parts/how-discovery-works/#limits-of-a-log",
      "what-is-copied-from-your-log": "user-guide/model-parts/how-discovery-works/#data-copied-from-the-log"
    },
    "user-guide/live-runs-and-connectors/scenarios/": {
      "script-an-experiment": "user-guide/live-runs-and-connectors/scenarios/#write-a-scenario",
      "close-an-arrival-and-open-it-again": "user-guide/live-runs-and-connectors/scenarios/#stop-and-resume-an-arrival",
      "record-what-a-change-was-for": "user-guide/live-runs-and-connectors/scenarios/#labels-of-a-change"
    },
    "user-guide/live-runs-and-connectors/outside-models/": {
      "ask-for-each-visitor": "user-guide/live-runs-and-connectors/outside-models/#request-a-decision-per-entity"
    },
    "testing/run-in-ci/": {
      "make-the-same-records-every-time": "testing/run-in-ci/#generate-repeatable-records",
      "try-it-on-your-machine": "testing/run-in-ci/#run-the-test-locally",
      "when-the-records-differ": "testing/run-in-ci/#differences-between-runs",
      "where-to-go-next": "testing/run-in-ci/#related-pages"
    },
    "testing/": {
      "find-your-test": "testing/#test-types",
      "two-kinds-of-fault": "testing/#fault-types"
    },
    "learn/inputs/local-replay/": {
      "what-to-do-about-it": "learn/inputs/local-replay/#model-the-arrivals"
    },
    "learn/inputs/changing-demand/": {
      "a-rush-lasts-longer-than-the-rush": "learn/inputs/changing-demand/#recovery-after-the-rush"
    },
    "learn/concepts/checking-and-validating/": {
      "work-a-case-by-hand": "learn/concepts/checking-and-validating/#compare-with-a-hand-calculation",
      "compare-with-the-real-shop": "learn/concepts/checking-and-validating/#compare-with-observed-data"
    },
    "learn/concepts/readiness-and-reporting/": {
      "ready-for-what": "learn/concepts/readiness-and-reporting/#purpose-of-the-model",
      "tell-it-to-a-manager": "learn/concepts/readiness-and-reporting/#summary-for-a-decision"
    },
    "get-started/local-services/": {
      "start-what-an-example-needs": "get-started/local-services/#start-the-services-of-an-example"
    },
    "about/compatibility/": {
      "what-1x-keeps": "about/compatibility/#stable-parts-of-1x",
      "what-is-not-covered": "about/compatibility/#parts-without-a-guarantee",
      "no-silent-change-to-results": "about/compatibility/#changes-to-results",
      "how-it-is-tested": "about/compatibility/#tests"
    },
    "server/from-a-terminal/": {
      "name-the-server": "server/from-a-terminal/#address-and-login",
      "schedules-secrets-and-tests-of-an-agent": "server/from-a-terminal/#schedules-secrets-and-evaluations"
    },
    "server/ai-agents/": {
      "say-what-it-may-change": "server/ai-agents/#limits-of-the-agent",
      "what-the-tools-do": "server/ai-agents/#tools-and-rules",
      "let-an-agent-add-simulations": "server/ai-agents/#add-simulations-with-the-tools",
      "other-ways-for-an-agent": "server/ai-agents/#related-tools"
    },
    "server/secrets/": {
      "or-use-a-variable-of-the-server": "server/secrets/#environment-variables-of-the-server",
      "what-is-hidden": "server/secrets/#masked-values",
      "where-they-are-kept": "server/secrets/#storage-and-encryption-key",
      "read-them-from-a-store-of-your-own": "server/secrets/#custom-secret-store"
    },
    "server/schedules/": {
      "a-run-that-never-ends": "server/schedules/#continuous-run",
      "when-a-schedule-starts-nothing": "server/schedules/#troubleshooting"
    },
    "server/simulations-and-versions/": {
      "what-a-folder-holds": "server/simulations-and-versions/#folder-contents",
      "how-a-version-is-checked": "server/simulations-and-versions/#version-check"
    },
    "server/runs/": {
      "start-with-other-values": "server/runs/#start-values",
      "what-the-server-keeps": "server/runs/#stored-run-data"
    },
    "server/first-run/": {
      "change-it-while-it-runs": "server/first-run/#change-the-run",
      "stop-it": "server/first-run/#stop-the-run"
    },
    "server/browser-ui/": {
      "use-a-colleagues-server": "server/browser-ui/#address-and-login",
      "one-simulation": "server/browser-ui/#simulation-page",
      "one-run": "server/browser-ui/#run-page"
    },
    "cli/": {
      "from-a-file-to-an-answer": "cli/#typical-workflow",
      "which-commands-take-your-model": "cli/#commands-and-model-forms",
      "shop-of-these-pages": "cli/#example-model",
      "desflow-check": "cli/check/#desflow-check",
      "desflow-clean": "cli/clean/#desflow-clean",
      "desflow-compare": "cli/compare/#desflow-compare",
      "desflow-discover": "cli/discover/#desflow-discover",
      "desflow-dist": "cli/dist/#desflow-dist",
      "desflow-examples": "cli/examples/#desflow-examples",
      "desflow-examples-get": "cli/examples/#desflow-examples-get",
      "desflow-examples-list": "cli/examples/#desflow-examples-list",
      "desflow-experiment": "cli/experiment/#desflow-experiment",
      "desflow-explain": "cli/explain/#desflow-explain",
      "desflow-fit": "cli/fit/#desflow-fit",
      "desflow-mcp": "cli/mcp/#desflow-mcp",
      "desflow-payload": "cli/payload/#desflow-payload",
      "desflow-remote": "cli/remote/#desflow-remote",
      "desflow-report": "cli/report/#desflow-report",
      "desflow-run": "cli/run/#desflow-run",
      "desflow-schema": "cli/schema/#desflow-schema",
      "desflow-serve": "cli/serve/#desflow-serve",
      "desflow-test": "cli/test/#desflow-test",
      "desflow-warmup": "cli/warmup/#desflow-warmup",
      "desflow-worker": "cli/worker/#desflow-worker",
      "get-an-example": "cli/examples/#desflow-examples-get",
      "check-a-file-before-you-run-it": "cli/check/#desflow-check",
      "check-it-before-a-long-run": "cli/explain/#desflow-explain",
      "run-it": "cli/run/#desflow-run",
      "find-the-warm-up": "cli/warmup/#desflow-warmup",
      "compare-designs": "cli/experiment/#desflow-experiment",
      "fit-measured-times": "cli/fit/#desflow-fit",
      "convert-parameters": "cli/dist/#desflow-dist",
      "model-an-event-log": "cli/discover/#desflow-discover",
      "set-up-an-editor": "cli/schema/#desflow-schema",
      "serve-the-commands-to-an-assistant": "cli/mcp/#desflow-mcp",
      "run-the-server": "cli/serve/#desflow-serve",
      "how-it-works": "user-guide/results/how-explain-works/#graph",
      "what-it-is": "cli/#commands",
      "how-to-use-it": "cli/#typical-workflow",
      "stability-and-limits": "cli/#exit-codes"
    },
    "how-to/modelling/wait-for-one-or-all/": {
      "park-a-task-until-another-resumes-it": "user-guide/tasks-and-processes/advanced-waiting/#park-a-task-until-another-resumes-it",
      "wait-for-a-computed-number-of-branches": "user-guide/tasks-and-processes/advanced-waiting/#wait-for-a-computed-number-of-branches"
    },
    "user-guide/writing-a-model/best-practices/": {
      "choose-names-you-can-keep": "user-guide/writing-a-model/best-practices/#use-stable-names",
      "choose-the-form": "user-guide/writing-a-model/#which-to-choose",
      "how-it-works": "user-guide/writing-a-model/best-practices/#check-the-file-before-a-run",
      "use-a-generator-before-an-expression": "user-guide/writing-a-model/best-practices/#keep-formulas-short",
      "use-a-generator-with-a-good-name": "user-guide/writing-a-model/best-practices/#keep-formulas-short",
      "write-one-formula-for-each-var": "user-guide/writing-a-model/best-practices/#keep-formulas-short",
      "move-logic-to-python": "user-guide/writing-a-model/best-practices/#keep-formulas-short",
      "plan-what-changes-during-a-run": "user-guide/writing-a-model/best-practices/#put-numbers-that-change-under-variables",
      "test-the-model": "user-guide/writing-a-model/best-practices/#write-a-test",
      "what-it-is": "user-guide/writing-a-model/best-practices/#start-small",
      "how-to-use-it": "user-guide/writing-a-model/best-practices/#start-small"
    },
    "user-guide/writing-a-model/low-level-api/": {
      "pack-one-order": "user-guide/writing-a-model/low-level-api/#task-process",
      "let-orders-arrive": "user-guide/writing-a-model/low-level-api/#arrival-process",
      "measure-something-yourself": "user-guide/writing-a-model/low-level-api/#custom-statistics",
      "change-the-shop-from-inside": "user-guide/writing-a-model/low-level-api/#change-parameters-from-a-process",
      "when-something-goes-wrong": "user-guide/writing-a-model/low-level-api/#errors",
      "low-level-forms-of-the-keys": "reference/python-rules/#low-level-forms-of-the-keys",
      "read-a-value-an-expression-and-a-trace": "reference/python-rules/#read-a-value-an-expression-and-a-trace",
      "how-it-works": "user-guide/writing-a-model/low-level-api/#six-steps",
      "stability-and-limits": "reference/python-rules/#low-level-checks",
      "what-it-is": "user-guide/writing-a-model/low-level-api/#six-steps",
      "how-to-use-it": "user-guide/writing-a-model/low-level-api/#set-up-the-shop",
      "start-the-processes-and-run": "user-guide/writing-a-model/low-level-api/#start-and-run"
    },
    "user-guide/writing-a-model/builder-api/": {
      "first-describe-then-run": "user-guide/writing-a-model/builder-api/#structure-of-a-builder-program",
      "add-what-is-around-it": "user-guide/writing-a-model/builder-api/#add-scenarios-and-connectors",
      "run-it": "user-guide/writing-a-model/builder-api/#run-the-model",
      "arguments-for-the-keys-of-a-blueprint": "reference/python-rules/#builder-arguments-by-call",
      "how-it-works": "user-guide/writing-a-model/builder-api/#structure-of-a-builder-program",
      "stability-and-limits": "reference/python-rules/#refused-arguments",
      "what-it-is": "user-guide/writing-a-model/builder-api/#structure-of-a-builder-program",
      "how-to-use-it": "user-guide/writing-a-model/builder-api/#write-the-model"
    },
    "user-guide/writing-a-model/": {
      "why-you-can-change-your-mind": "user-guide/writing-a-model/#change-the-form-later",
      "read-next": "user-guide/writing-a-model/#related-pages",
      "what-it-is": "user-guide/writing-a-model/#change-the-form-later",
      "how-to-use-it": "user-guide/writing-a-model/#which-to-choose",
      "how-it-works": "user-guide/writing-a-model/#change-the-form-later"
    },
    "server/test-an-agent/": {
      "describe-what-can-go-wrong": "server/test-an-agent/#define-the-faults",
      "test-an-assistant": "server/test-an-agent/#connect-an-assistant",
      "test-your-own-agent": "server/test-an-agent/#score-an-agent-from-a-program",
      "plant-a-harder-fault": "server/test-an-agent/#example-two-label-printers",
      "what-the-agent-sees": "server/test-an-agent/#tools-of-the-agent",
      "read-the-score": "server/test-an-agent/#score",
      "keep-the-test-fair": "server/test-an-agent/#isolate-the-agent",
      "train-an-agent-with-openenv": "server/openenv/#start-the-environment"
    },
    "user-guide/live-runs-and-connectors/delivery-faults/": {
      "what-can-go-wrong": "user-guide/live-runs-and-connectors/delivery-faults/#fault-types",
      "give-a-sink-its-faults": "user-guide/live-runs-and-connectors/delivery-faults/#configure-the-faults",
      "choose-which-records-can-be-faulted": "user-guide/live-runs-and-connectors/delivery-faults/#select-records",
      "switch-a-fault-on-and-off": "user-guide/live-runs-and-connectors/delivery-faults/#change-a-fault-rate-during-a-run",
      "check-a-pipeline-against-the-truth": "user-guide/live-runs-and-connectors/delivery-faults/#compare-with-the-fault-log",
      "good-to-know": "user-guide/live-runs-and-connectors/delivery-faults/#rules-and-limits",
      "how-it-works": "user-guide/live-runs-and-connectors/delivery-faults/#rules-and-limits",
      "stability-and-limits": "user-guide/live-runs-and-connectors/delivery-faults/#rules-and-limits"
    },
    "user-guide/live-runs-and-connectors/egress/": {
      "which-sink": "user-guide/live-runs-and-connectors/egress/#sink-types",
      "choose-what-each-sink-gets": "user-guide/live-runs-and-connectors/egress/#filter-records-by-sink",
      "write-the-value-alone": "user-guide/live-runs-and-connectors/egress/#omit-the-envelope",
      "when-a-sink-is-slow-or-breaks": "user-guide/live-runs-and-connectors/egress/#backpressure-and-failures",
      "what-is-lost-or-arrives-twice": "user-guide/live-runs-and-connectors/egress/#delivery-guarantees",
      "when-a-sink-is-slow": "user-guide/live-runs-and-connectors/egress/#backpressure-and-failures",
      "kafka": "user-guide/live-runs-and-connectors/message-sinks/#kafka",
      "redis": "user-guide/live-runs-and-connectors/message-sinks/#redis",
      "http": "user-guide/live-runs-and-connectors/service-sinks/#http",
      "opentelemetry": "user-guide/live-runs-and-connectors/service-sinks/#opentelemetry",
      "parquet-and-json-lines": "how-to/storage-and-tables/cloud-storage/#choose-the-store",
      "iceberg": "how-to/storage-and-tables/iceberg-tables/#choose-the-catalog",
      "postgresql": "user-guide/live-runs-and-connectors/message-sinks/#postgresql",
      "in-memory": "how-to/storage-and-tables/keep-records-in-memory/#add-the-sink",
      "how-it-works": "user-guide/live-runs-and-connectors/egress/#backpressure-and-failures",
      "stability-and-limits": "user-guide/live-runs-and-connectors/egress/#backpressure-and-failures",
      "what-it-is": "user-guide/live-runs-and-connectors/egress/#sink-types",
      "egress-batching-and-delivery": "user-guide/live-runs-and-connectors/egress/#batch-size-and-flush-interval"
    },
    "user-guide/live-runs-and-connectors/ingress/": {
      "which-connector": "user-guide/live-runs-and-connectors/ingress/#connector-types",
      "when-a-change-lands": "user-guide/live-runs-and-connectors/ingress/#time-of-a-change",
      "when-a-message-is-wrong": "user-guide/live-runs-and-connectors/ingress/#invalid-messages",
      "how-it-works": "user-guide/live-runs-and-connectors/ingress/#time-of-a-change",
      "stability-and-limits": "user-guide/live-runs-and-connectors/ingress/#invalid-messages"
    },
    "user-guide/live-runs-and-connectors/": {
      "what-you-can-do": "user-guide/live-runs-and-connectors/#pages",
      "how-it-works": "user-guide/live-runs-and-connectors/#three-threads",
      "one-run-three-workers": "user-guide/live-runs-and-connectors/#three-threads",
      "threads": "user-guide/live-runs-and-connectors/#three-threads",
      "threads-and-queues": "user-guide/live-runs-and-connectors/#three-threads",
      "two-kinds-of-queue": "user-guide/live-runs-and-connectors/#three-threads",
      "processes-that-desflow-starts": "user-guide/live-runs-and-connectors/#three-threads",
      "processes-the-environment-starts": "user-guide/live-runs-and-connectors/#three-threads",
      "read-the-code": "user-guide/live-runs-and-connectors/#three-threads",
      "for-contributors": "user-guide/live-runs-and-connectors/#three-threads",
      "how-a-yaml-file-becomes-builder-calls": "user-guide/writing-a-model/#change-the-form-later",
      "what-desflow-adds-to-simpy": "simpy/coming-from-simpy/#differences-from-simpy",
      "simpy-and-desflow": "simpy/coming-from-simpy/#differences-from-simpy",
      "what-a-low-level-script-uses": "simpy/coming-from-simpy/#differences-from-simpy",
      "one-run-from-start-to-end": "user-guide/time-and-pacing/drive-a-run/#steps-of-run",
      "what-run-does": "user-guide/time-and-pacing/drive-a-run/#steps-of-run",
      "what-the-environment-holds": "user-guide/time-and-pacing/drive-a-run/#steps-of-run",
      "how-a-builder-script-becomes-a-run": "user-guide/time-and-pacing/drive-a-run/#steps-of-run",
      "rules-of-the-simulation": "user-guide/time-and-pacing/#rules-of-the-simulation",
      "what-it-is": "user-guide/live-runs-and-connectors/#pages",
      "how-to-use-it": "user-guide/live-runs-and-connectors/#pages"
    },
    "user-guide/live-runs-and-connectors/live-parameters/": {
      "what-happens-then": "user-guide/live-runs-and-connectors/live-parameters/#effect-of-a-change",
      "which-values-are-allowed": "user-guide/live-runs-and-connectors/live-parameters/#allowed-values",
      "know-whether-a-change-was-refused": "user-guide/live-runs-and-connectors/live-parameters/#refused-changes",
      "follow-every-change": "user-guide/live-runs-and-connectors/live-parameters/#change-records",
      "how-a-value-gets-in": "user-guide/live-runs-and-connectors/live-parameters/#order-of-processing",
      "example-models-that-learn-outside": "user-guide/live-runs-and-connectors/outside-models/#write-the-model",
      "know-what-a-path-accepts": "user-guide/live-runs-and-connectors/live-parameters/#allowed-values",
      "script-an-experiment": "user-guide/live-runs-and-connectors/scenarios/#write-a-scenario",
      "repeat-a-step-every-day": "user-guide/live-runs-and-connectors/scenarios/#repeat-a-step-every-day",
      "random-incidents": "user-guide/live-runs-and-connectors/scenarios/#random-incidents",
      "record-what-a-change-was-for": "user-guide/live-runs-and-connectors/scenarios/#labels-of-a-change",
      "how-it-works": "user-guide/live-runs-and-connectors/live-parameters/#order-of-processing",
      "under-live-changes": "user-guide/live-runs-and-connectors/live-parameters/#effect-of-a-change",
      "stability-and-limits": "user-guide/live-runs-and-connectors/live-parameters/#allowed-values"
    },
    "user-guide/results/experiment-results/": {
      "how-it-works": "user-guide/results/experiment-results/#compare-designs"
    },
    "user-guide/results/replications/": {
      "what-the-sinks-receive": "user-guide/results/replications/#records-of-replications",
      "how-it-is-computed": "user-guide/results/replications/#calculation",
      "how-it-works": "user-guide/results/replications/#calculation",
      "read-the-result": "user-guide/results/replications/#read-the-result-in-python",
      "stability-and-limits": "user-guide/results/replications/#all-options"
    },
    "user-guide/results/statistics/": {
      "read-the-names": "user-guide/results/statistics/#names-of-the-statistics",
      "add-readings-of-your-own": "user-guide/results/statistics/#custom-readings",
      "how-it-works": "user-guide/results/what-statistics-count/#averages-over-time",
      "which-entities-a-count-covers": "user-guide/results/what-statistics-count/#entities-in-a-statistic",
      "stability-and-limits": "user-guide/results/statistics/#choose-a-level"
    },
    "user-guide/time-and-pacing/run-length/": {
      "two-things-at-the-same-moment": "user-guide/time-and-pacing/run-length/#order-at-one-instant",
      "run-length": "user-guide/time-and-pacing/run-length/#end-after-a-time",
      "run-length_1": "user-guide/time-and-pacing/run-length/#end-after-a-time",
      "start-with-open-work": "user-guide/time-and-pacing/open-work/#list-the-open-orders",
      "step-and-peek": "user-guide/time-and-pacing/drive-a-run/#step-and-peek",
      "run-in-segments": "user-guide/time-and-pacing/drive-a-run/#run-in-segments",
      "how-it-works": "user-guide/time-and-pacing/run-length/#order-at-one-instant"
    },
    "user-guide/time-and-pacing/clocks-and-pacing/": {
      "go-on-after-a-pause": "user-guide/time-and-pacing/clocks-and-pacing/#resume-after-a-pause",
      "how-it-works": "user-guide/time-and-pacing/clocks-and-pacing/#go-live"
    },
    "user-guide/model-parts/event-logs/": {
      "what-the-log-must-look-like": "user-guide/model-parts/event-logs/#log-format",
      "let-desflow-improve-the-model": "user-guide/model-parts/event-logs/#tune-the-model",
      "no-log-use-sample-records": "user-guide/model-parts/event-logs/#models-from-sample-records",
      "good-to-know": "user-guide/model-parts/event-logs/#rules-and-limits",
      "prepare-the-log": "user-guide/model-parts/event-logs/#log-format",
      "read-a-log-from-another-system": "user-guide/model-parts/log-sources/#databases-tables-and-topics",
      "read-a-log-with-several-kinds-of-object": "user-guide/model-parts/log-sources/#object-centric-logs",
      "discover-a-model": "user-guide/model-parts/event-logs/#write-a-model-from-the-log",
      "tune-and-score-the-model": "user-guide/model-parts/event-logs/#tune-the-model",
      "write-a-payload-without-a-log": "user-guide/model-parts/event-logs/#models-from-sample-records",
      "how-it-works": "user-guide/model-parts/how-discovery-works/#order-of-the-steps",
      "fields": "user-guide/model-parts/how-discovery-works/#fields",
      "tuning": "user-guide/model-parts/how-discovery-works/#tuning",
      "stability-and-limits": "user-guide/model-parts/event-logs/#rules-and-limits"
    },
    "user-guide/model-parts/input-fitting/": {
      "can-you-trust-it": "user-guide/model-parts/input-fitting/#quality-of-the-fit",
      "how-the-best-one-is-found": "user-guide/model-parts/input-fitting/#selection-method",
      "how-it-works": "user-guide/model-parts/input-fitting/#selection-method",
      "how-the-best-is-chosen": "user-guide/model-parts/input-fitting/#selection-method",
      "read-the-result": "user-guide/model-parts/input-fitting/#results-in-python",
      "outcomes": "user-guide/model-parts/input-fitting/#when-a-distribution-is-not-used",
      "load-the-settings": "user-guide/model-parts/input-fitting/#load-the-result",
      "stability-and-limits": "user-guide/model-parts/input-fitting/#quality-of-the-fit"
    },
    "user-guide/model-parts/": {
      "find-what-happens-in-your-process": "user-guide/model-parts/#pages-by-subject",
      "all-parts-and-their-names": "user-guide/model-parts/#terms",
      "what-it-is": "user-guide/model-parts/#terms",
      "how-to-use-it": "user-guide/model-parts/#pages-by-subject",
      "how-it-works": "user-guide/time-and-pacing/drive-a-run/#steps-of-run"
    },
    "user-guide/model-parts/stores-and-containers/": {
      "what-you-can-measure": "user-guide/model-parts/stores-and-containers/#statistics",
      "how-it-is-served": "user-guide/model-parts/stores-and-containers/#order-of-service",
      "declare-them": "user-guide/model-parts/stores-and-containers/#declare-them",
      "rank-the-waiting-gets-and-puts": "user-guide/model-parts/advanced-stores/#order-of-service",
      "custom-store-and-container-types": "user-guide/model-parts/advanced-stores/#custom-store-types",
      "registry-paths-readings-and-conditions": "user-guide/model-parts/advanced-stores/#read-the-content",
      "how-it-works": "user-guide/model-parts/stores-and-containers/#order-of-service",
      "under-live-changes": "user-guide/model-parts/stores-and-containers/#change-the-stock-during-a-run",
      "stability-and-limits": "user-guide/model-parts/stores-and-containers/#order-of-service",
      "example-fuel-dock": "user-guide/model-parts/advanced-stores/#example-loading-lane"
    },
    "user-guide/resources/custom-resource-types/": {
      "write-your-own-resource": "user-guide/resources/custom-resource-types/#write-a-resource-class",
      "what-you-can-change": "user-guide/resources/custom-resource-types/#methods-to-override",
      "how-it-works": "user-guide/resources/custom-resource-types/#methods-to-override",
      "how-to-use-it": "user-guide/resources/custom-resource-types/#write-a-resource-class"
    },
    "user-guide/resources/several-resources/": {
      "take-two-at-once-or-hand-one-on": "user-guide/resources/several-resources/#request-several-resources",
      "always-take-them-in-the-same-order": "user-guide/resources/several-resources/#avoid-deadlock",
      "little-room-between-two-machines": "user-guide/resources/several-resources/#blocking-and-finite-buffers",
      "several-resources": "user-guide/resources/several-resources/#request-several-resources",
      "how-to-use-it": "user-guide/resources/several-resources/#request-several-resources",
      "how-it-works": "user-guide/resources/several-resources/#avoid-deadlock"
    },
    "user-guide/resources/priority-and-preemption/": {
      "rank-the-line-by-an-expression": "user-guide/resources/priority-and-preemption/#rank-the-queue-by-an-expression",
      "read-who-holds-a-unit": "user-guide/resources/priority-and-preemption/#read-the-users-of-a-resource",
      "breakdowns": "how-to/modelling/breakdowns/#give-the-resource-a-breakdown",
      "how-it-works": "user-guide/resources/priority-and-preemption/#preemption"
    },
    "user-guide/model-parts/advanced-stores/": {
      "add-without-waiting": "user-guide/model-parts/advanced-stores/#overflow",
      "who-is-served-first": "user-guide/model-parts/advanced-stores/#order-of-service",
      "ask-what-is-inside": "user-guide/model-parts/advanced-stores/#read-the-content",
      "write-your-own-type": "user-guide/model-parts/advanced-stores/#custom-store-types",
      "example-fuel-dock": "user-guide/model-parts/advanced-stores/#example-loading-lane"
    },
    "how-to/modelling/dynamic-topology/": {
      "declare-the-resource-with-no-units-instead": "how-to/modelling/dynamic-topology/#declare-the-resource-with-no-units",
      "keep-the-resources-in-a-mapping": "how-to/modelling/dynamic-topology/#create-the-resource-in-a-process",
      "register-a-parameter-for-the-new-resource": "how-to/modelling/dynamic-topology/#create-the-resource-in-a-process",
      "create-the-resource-and-add-it": "how-to/modelling/dynamic-topology/#create-the-resource-in-a-process",
      "start-work-on-the-new-resource": "how-to/modelling/dynamic-topology/#create-the-resource-in-a-process"
    },
    "user-guide/resources/named-units/": {
      "who-takes-the-next-order": "user-guide/resources/named-units/#selection-of-a-unit",
      "good-to-know": "user-guide/resources/named-units/#rules-and-limits",
      "example-open-orders": "user-guide/time-and-pacing/open-work/#example-open-orders"
    },
    "user-guide/resources/units-and-queues/": {
      "how-a-unit-is-given-out": "user-guide/resources/units-and-queues/#order-of-grants",
      "named-units": "user-guide/resources/named-units/#speeds-and-working-hours",
      "skills": "user-guide/resources/named-units/#skills",
      "cancel-and-release": "user-guide/resources/units-and-queues/#order-of-grants",
      "make-a-family-of-resources": "user-guide/resources/units-and-queues/#several-resources-of-one-kind",
      "registry-paths-and-readings": "user-guide/resources/units-and-queues/#parameters-and-readings",
      "under-live-changes": "user-guide/resources/units-and-queues/#change-the-capacity-during-a-run",
      "how-it-works": "user-guide/resources/units-and-queues/#order-of-grants",
      "stability-and-limits": "user-guide/resources/units-and-queues/#change-the-capacity-during-a-run",
      "example-open-orders": "user-guide/time-and-pacing/open-work/#example-open-orders"
    },
    "user-guide/tasks-and-processes/decisions/": {
      "ask-a-function": "user-guide/tasks-and-processes/decisions/#decisions-from-a-function",
      "ask-a-program-over-kafka": "user-guide/tasks-and-processes/decisions/#decisions-over-kafka",
      "how-long-does-the-run-wait": "user-guide/tasks-and-processes/decisions/#timeouts-and-pacing",
      "repeat-the-decisions-of-a-run": "user-guide/tasks-and-processes/decisions/#replay-recorded-decisions",
      "write-your-own-source": "user-guide/tasks-and-processes/decisions/#custom-decision-source",
      "good-to-know": "user-guide/tasks-and-processes/decisions/#rules-and-limits",
      "how-it-works": "user-guide/tasks-and-processes/decisions/#timeouts-and-pacing",
      "set-the-limits-of-a-source": "user-guide/tasks-and-processes/decisions/#timeouts-and-pacing",
      "stability-and-limits": "user-guide/tasks-and-processes/decisions/#rules-and-limits"
    },
    "user-guide/tasks-and-processes/processes/": {
      "see-what-runs-now": "user-guide/tasks-and-processes/processes/#list-active-processes",
      "how-it-works": "user-guide/tasks-and-processes/processes/#what-a-process-can-do",
      "stability-and-limits": "user-guide/tasks-and-processes/processes/#a-process"
    },
    "user-guide/tasks-and-processes/failures/": {
      "when-nobody-handles-it": "user-guide/tasks-and-processes/failures/#unhandled-failures",
      "errors-you-can-catch": "user-guide/tasks-and-processes/failures/#error-classes",
      "failures": "user-guide/tasks-and-processes/failures/#let-a-task-fail",
      "declare-a-failure": "user-guide/tasks-and-processes/failures/#let-a-task-fail",
      "handle-a-failure-nobody-handles": "user-guide/tasks-and-processes/failures/#unhandled-failures",
      "how-it-works": "user-guide/tasks-and-processes/failures/#let-a-task-fail"
    },
    "user-guide/tasks-and-processes/signals-and-waiting/": {
      "what-can-a-task-wait-for": "user-guide/tasks-and-processes/signals-and-waiting/#wait-conditions",
      "signals-that-happen-once-and-signals-that-repeat": "user-guide/tasks-and-processes/signals-and-waiting/#one-time-and-repeating-signals",
      "give-values-to-a-child-flow-and-get-some-back": "user-guide/tasks-and-processes/signals-and-waiting/#pass-values-to-and-from-a-child-flow",
      "wait-for-work-that-already-runs": "user-guide/tasks-and-processes/signals-and-waiting/#wait-for-a-running-process",
      "start-work-and-do-not-wait": "user-guide/tasks-and-processes/signals-and-waiting/#start-a-process-without-waiting",
      "good-to-know": "user-guide/tasks-and-processes/signals-and-waiting/#rules-and-limits",
      "wait-signals-and-child-flows": "user-guide/tasks-and-processes/signals-and-waiting/#wait-conditions",
      "one-shot-signals": "user-guide/tasks-and-processes/signals-and-waiting/#one-time-and-repeating-signals",
      "park-a-task-until-another-resumes-it": "user-guide/tasks-and-processes/advanced-waiting/#park-a-task-until-another-resumes-it",
      "wait-for-a-computed-number-of-branches": "user-guide/tasks-and-processes/advanced-waiting/#wait-for-a-computed-number-of-branches",
      "name-an-event-and-cancel-it": "user-guide/tasks-and-processes/advanced-waiting/#name-an-event-and-cancel-it",
      "pick-a-member-of-a-family": "user-guide/tasks-and-processes/advanced-waiting/#pick-a-member-of-a-family",
      "start-a-flow-without-waiting": "user-guide/tasks-and-processes/signals-and-waiting/#start-a-process-without-waiting",
      "be-told-when-a-flow-ends": "user-guide/tasks-and-processes/actions-on-events/#end-of-a-flow",
      "actions-when-an-event-happens": "user-guide/tasks-and-processes/actions-on-events/#actions-at-the-end-of-a-task",
      "stability-and-limits": "user-guide/tasks-and-processes/signals-and-waiting/#rules-and-limits",
      "how-it-works": "user-guide/tasks-and-processes/signals-and-waiting/#rules-and-limits"
    },
    "user-guide/tasks-and-processes/tasks/": {
      "leave-the-line": "user-guide/tasks-and-processes/tasks/#reneging",
      "what-a-task-does-step-by-step": "user-guide/tasks-and-processes/tasks/#steps-of-a-task",
      "what-run-does": "user-guide/time-and-pacing/drive-a-run/#steps-of-run",
      "what-apptask-does": "user-guide/tasks-and-processes/tasks/#steps-of-a-task",
      "stability-and-limits": "user-guide/tasks-and-processes/tasks/#steps-of-a-task",
      "how-it-works": "user-guide/tasks-and-processes/tasks/#steps-of-a-task"
    },
    "user-guide/model-parts/arrivals-from-data/": {
      "how-it-works": "user-guide/model-parts/arrivals-from-data/#rules-and-limits",
      "stability-and-limits": "user-guide/model-parts/arrivals-from-data/#rules-and-limits"
    },
    "user-guide/writing-a-model/blueprints/": {
      "look-before-you-run": "user-guide/writing-a-model/blueprints/#preview-a-run",
      "when-something-is-wrong": "user-guide/writing-a-model/blueprints/#error-messages",
      "values-that-change": "user-guide/writing-a-model/blueprints/#generated-values",
      "add-python-where-you-need-it": "user-guide/writing-a-model/blueprints/#python-functions",
      "look-things-up": "user-guide/writing-a-model/blueprints/#reference-pages",
      "names-an-expression-reads": "reference/expressions/#names",
      "how-it-works": "reference/blueprint-rules/#order-of-processing",
      "generated-values": "user-guide/writing-a-model/blueprints/#generated-values",
      "preview-the-records": "reference/blueprint-rules/#previews",
      "run-on-your-own-environment": "reference/blueprint-rules/#custom-environment",
      "security": "user-guide/writing-a-model/blueprints/#python-functions",
      "include-a-file": "user-guide/writing-a-model/blueprints/#split-a-long-file",
      "settings-per-environment": "user-guide/writing-a-model/blueprints/#use-one-file-in-several-places",
      "stability-and-limits": "user-guide/writing-a-model/blueprints/#error-messages"
    },
    "learn/shop-logic/interruptions/": {
      "let-express-orders-take-the-packer": "learn/shop-logic/interruptions/#preempt-the-packer",
      "choose-what-happens-to-the-other-order": "learn/shop-logic/interruptions/#handle-the-interrupted-order",
      "interrupt-orders-yourself": "learn/shop-logic/interruptions/#interrupt-from-another-task",
      "compare-the-three-answers": "learn/shop-logic/interruptions/#compare-the-three-rules",
      "interrupt-a-task": "learn/shop-logic/interruptions/#interrupt-from-another-task",
      "resume-restart-or-abandon": "learn/shop-logic/interruptions/#handle-the-interrupted-order"
    },
    "learn/shop-logic/stock/": {
      "put-boxes-on-a-shelf": "learn/shop-logic/stock/#create-the-container",
      "bring-new-boxes": "learn/shop-logic/stock/#refill-the-container",
      "watch-the-shelf-run-out": "learn/shop-logic/stock/#read-the-stock-level",
      "take-and-restock": "learn/shop-logic/stock/#take-a-box-for-each-order",
      "watch-the-level": "learn/shop-logic/stock/#read-the-stock-level",
      "hold-stock": "learn/shop-logic/stock/#create-the-container"
    },
    "learn/studies/trusting-results/": {
      "run-it-with-other-seeds": "learn/studies/trusting-results/#run-replications",
      "leave-out-the-start": "learn/studies/trusting-results/#remove-the-warm-up",
      "plot-the-start": "learn/studies/trusting-results/#remove-the-warm-up",
      "compare-warm-ups": "learn/studies/trusting-results/#remove-the-warm-up"
    },
    "learn/shop-logic/patience/": {
      "give-up-after-a-wait": "learn/shop-logic/patience/#renege-after-a-wait",
      "turn-orders-away": "learn/shop-logic/patience/#limit-the-queue",
      "compare-with-and-without-patience": "learn/shop-logic/patience/#compare-both-models",
      "do-not-report-the-wait-alone": "learn/shop-logic/patience/#report-waits-and-lost-orders",
      "refuse-to-join": "learn/shop-logic/patience/#limit-the-queue",
      "leave-after-a-wait": "learn/shop-logic/patience/#renege-after-a-wait",
      "count-who-left": "learn/shop-logic/patience/#compare-both-models"
    },
    "learn/shop-logic/flow-of-tasks/": {
      "wait-without-a-worker": "learn/shop-logic/flow-of-tasks/#delay-without-a-resource",
      "choose-at-random": "learn/shop-logic/flow-of-tasks/#route-at-random",
      "let-an-order-carry-values": "learn/shop-logic/flow-of-tasks/#attributes-of-an-order",
      "follow-one-order": "learn/shop-logic/flow-of-tasks/#trace-one-order",
      "count-the-extra-work": "learn/shop-logic/flow-of-tasks/#measure-the-rework",
      "networks-and-bottlenecks": "how-to/analysis/check-against-theory/#read-a-network-of-tasks",
      "out-of-stock": "learn/shop-logic/flow-of-tasks/#route-at-random",
      "carry-attributes": "learn/shop-logic/flow-of-tasks/#attributes-of-an-order",
      "rework": "learn/shop-logic/flow-of-tasks/#measure-the-rework",
      "chain-the-tasks": "learn/shop-logic/flow-of-tasks/#send-an-order-to-the-next-task"
    },
    "learn/inputs/choosing-inputs/": {
      "ask-someone-who-knows": "learn/inputs/choosing-inputs/#expert-estimates",
      "use-measured-times": "learn/inputs/choosing-inputs/#measured-times",
      "which-one-to-use": "learn/inputs/choosing-inputs/#choose-the-input",
      "measured-times": "learn/inputs/choosing-inputs/#measured-times",
      "an-experts-range": "learn/inputs/choosing-inputs/#expert-estimates",
      "same-mean-different-waits": "learn/inputs/choosing-inputs/#compare-the-waits"
    },
    "learn/inputs/fit-the-inputs/": {
      "does-the-choice-matter": "learn/inputs/fit-the-inputs/#try-both-close-fits",
      "load-the-settings": "learn/inputs/fit-the-inputs/#use-the-fit-in-the-model"
    },
    "gallery/": {
      "retail-records-go-to-postgresql-kafka-and-parquet": "gallery/data-generation/shops-and-customers/#retail-records-to-three-sinks",
      "a-film-rental-store-films-customers-rentals-payments-and-returns": "gallery/data-generation/shops-and-customers/#a-film-rental-store",
      "auction-streams-people-auctions-and-bids": "gallery/data-generation/shops-and-customers/#auctions-and-bids",
      "each-order-carries-the-tier-of-the-customer-who-placed-it": "gallery/data-generation/shops-and-customers/#orders-with-the-customers-tier",
      "a-shopper-keeps-adding-items-to-a-cart-then-pays-or-abandons-it": "gallery/data-generation/shops-and-customers/#carts-paid-or-abandoned",
      "visitors-drop-out-at-each-step-of-a-signup-funnel": "gallery/data-generation/shops-and-customers/#a-sign-up-funnel",
      "a-customer-tables-changes-are-written-to-kafka-and-each-delete-is-a-tombstone": "gallery/data-generation/shops-and-customers/#customer-changes-with-deletes",
      "a-stolen-card-makes-three-large-payments-seconds-after-a-normal-one": "gallery/data-generation/payments-and-bets/#a-stolen-card",
      "each-bet-is-settled-after-the-match-and-a-winner-is-paid-the-stake-times-the-odds": "gallery/data-generation/payments-and-bets/#bets-and-payouts",
      "stock-queries-read-the-latest-level-of-each-product": "gallery/data-generation/stock-trips-and-traces/#stock-levels-and-queries",
      "taxi-rides-with-a-pickup-a-drop-off-a-distance-and-a-fare": "gallery/data-generation/stock-trips-and-traces/#taxi-rides",
      "each-request-becomes-a-trace-of-nested-spans-and-each-child-span-names-its-parent": "gallery/data-generation/stock-trips-and-traces/#traces-of-nested-spans",
      "a-table-for-group-by-benchmarks": "gallery/data-generation/training-and-test-data/#a-table-for-group-by-tests",
      "messages-and-reviews-with-a-known-intent-or-sentiment": "gallery/data-generation/training-and-test-data/#messages-and-reviews-with-labels",
      "a-point-in-time-training-set-feature-records-and-the-label-that-follows-each": "gallery/data-generation/training-and-test-data/#a-point-in-time-training-set",
      "orders-wait-in-a-queue-when-all-packers-are-busy": "gallery/data-generation/queues-and-machines/#orders-wait-for-busy-packers",
      "a-machine-slows-down-as-it-wears-then-is-repaired": "gallery/data-generation/queues-and-machines/#a-machine-slows-as-it-wears",
      "capacity-drops-to-one-at-20-seconds-and-the-queue-grows": "gallery/data-generation/queues-and-machines/#capacity-drops-the-queue-grows",
      "callers-hang-up-when-they-wait-for-an-agent-for-longer-than-they-will-tolerate": "gallery/data-generation/queues-and-machines/#callers-hang-up",
      "urgent-support-tickets-are-served-before-older-tickets-of-lower-priority": "gallery/data-generation/queues-and-machines/#urgent-tickets-first",
      "an-audit-that-finds-an-issue-needs-a-follow-up-which-waits-for-the-same-two-auditors": "gallery/data-generation/queues-and-machines/#audits-and-follow-ups",
      "services-for-the-examples": "get-started/local-services/#start-the-services-of-an-example",
      "starting-a-profile": "get-started/local-services/#start-the-services-of-an-example",
      "endpoints-these-profiles-publish": "get-started/local-services/#connect-to-a-service"
    },
    "ai/": {
      "other-ways-to-teach-an-assistant": "ai/#documentation-as-plain-text",
      "install-the-skill": "ai/plugin/#install-the-plugin",
      "check-the-install": "ai/plugin/#check-the-install",
      "tasks": "ai/agent-skill/#tasks",
      "sources": "ai/agent-skill/#sources"
    },
    "reference/yaml-keys/": {
      "running-a-blueprint": "reference/blueprint-rules/#previews",
      "include-a-file": "user-guide/writing-a-model/blueprints/#split-a-long-file",
      "security": "user-guide/writing-a-model/blueprints/#python-functions",
      "resources-stores-and-containers": "reference/yaml-keys/#resources",
      "services-and-arrivals": "reference/yaml-keys/#services",
      "arrivals-and-services": "reference/yaml-keys/#arrivals",
      "ingress-and-egress": "reference/yaml-keys/#ingress",
      "changes-during-a-run": "reference/yaml-keys/#scenario",
      "statistics-and-sinks": "reference/yaml-keys/#stats"
    },
    "learn/concepts/a-simulation-study/": {
      "aic-and-the-ks-test": "user-guide/model-parts/input-fitting/#aic-and-the-ks-test"
    },
    "learn/concepts/queueing-basics/": {
      "pollaczek-khinchine-formula": "learn/concepts/queueing-basics/#variation-lengthens-waits"
    },
    "learn/concepts/common-mistakes/": {
      "busy-hour-figures": "learn/concepts/output-analysis/#busy-hour-figures"
    },
    "learn/first-model/first-simulation/": {
      "say-what-an-order-does": "learn/first-model/first-simulation/#write-the-task",
      "run-it": "learn/first-model/first-simulation/#run-the-model",
      "how-long-an-order-waits": "learn/first-model/first-simulation/#read-the-mean-wait",
      "keep-the-answer-as-a-test": "learn/first-model/first-simulation/#write-a-test",
      "busy-hour-figures": "learn/concepts/output-analysis/#busy-hour-figures",
      "test-the-model": "learn/first-model/first-simulation/#write-a-test",
      "what-you-get-and-why": "learn/first-model/first-simulation/#read-the-mean-wait",
      "what-you-add": "learn/first-model/first-simulation/#describe-the-shop"
    },
    "learn/first-model/queues-and-capacity/": {
      "work-out-the-load": "learn/first-model/queues-and-capacity/#calculate-the-load",
      "three-packers-are-enough": "learn/first-model/queues-and-capacity/#compare-with-three-packers",
      "explain-the-load": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run",
      "networks-and-bottlenecks": "how-to/analysis/check-against-theory/#read-a-network-of-tasks",
      "tuning": "cli/explain/#desflow-explain",
      "run-it-with-more-packers": "learn/first-model/queues-and-capacity/#compare-with-three-packers",
      "waits-near-full-use": "learn/first-model/queues-and-capacity/#calculate-the-load",
      "find-the-bottleneck": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run"
    },
    "user-guide/resources/": {
      "find-your-page": "user-guide/resources/#pages",
      "how-it-works": "user-guide/resources/#pages",
      "how-to-use-it": "user-guide/resources/#pages",
      "pages-in-this-section": "user-guide/resources/#pages",
      "task-priority": "user-guide/resources/priority-and-preemption/#task-priority",
      "preemption": "user-guide/resources/priority-and-preemption/#preemption",
      "several-resources": "user-guide/resources/several-resources/#request-several-resources",
      "breakdowns": "how-to/modelling/breakdowns/#give-the-resource-a-breakdown",
      "custom-resource-types": "user-guide/resources/custom-resource-types/#custom-resource-types",
      "example-interruptions": "user-guide/resources/priority-and-preemption/#example-interruptions",
      "example-competing-resources": "user-guide/resources/several-resources/#example-competing-resources"
    },
    "gallery/simulation-models/backfill-live/": {
      "get-two-details-right": "gallery/simulation-models/backfill-live/#split-the-records-at-go-live",
      "why-one-run-rather-than-two": "user-guide/time-and-pacing/clocks-and-pacing/#go-live",
      "how-the-three-settings-fit-together": "user-guide/time-and-pacing/clocks-and-pacing/#go-live",
      "two-details-to-get-right": "gallery/simulation-models/backfill-live/#split-the-records-at-go-live",
      "what-the-run-logs": "gallery/simulation-models/backfill-live/#check-the-result",
      "low-level-api": "user-guide/time-and-pacing/clocks-and-pacing/#go-live"
    },
    "user-guide/tasks-and-processes/": {
      "find-your-page": "user-guide/tasks-and-processes/#pages",
      "how-it-works": "user-guide/tasks-and-processes/#one-task-in-eight-steps",
      "how-to-use-it": "user-guide/tasks-and-processes/#pages",
      "pages-in-this-section": "user-guide/tasks-and-processes/#pages",
      "a-process": "user-guide/tasks-and-processes/processes/#a-process",
      "processes-and-the-low-level-api": "user-guide/tasks-and-processes/processes/#what-a-process-can-do",
      "wait-signals-and-child-flows": "user-guide/tasks-and-processes/signals-and-waiting/#wait-conditions",
      "one-shot-signals": "user-guide/tasks-and-processes/signals-and-waiting/#one-time-and-repeating-signals",
      "start-a-flow-without-waiting": "user-guide/tasks-and-processes/signals-and-waiting/#start-a-process-without-waiting",
      "be-told-when-a-flow-ends": "user-guide/tasks-and-processes/actions-on-events/#end-of-a-flow",
      "actions-when-an-event-happens": "user-guide/tasks-and-processes/actions-on-events/#actions-at-the-end-of-a-task",
      "failures": "user-guide/tasks-and-processes/failures/#let-a-task-fail",
      "example-process-interaction": "user-guide/tasks-and-processes/processes/#example-process-interaction",
      "example-process-events": "user-guide/tasks-and-processes/signals-and-waiting/#example-process-events"
    },
    "user-guide/time-and-pacing/": {
      "find-your-page": "user-guide/time-and-pacing/#pages",
      "how-it-works": "user-guide/time-and-pacing/#three-clocks",
      "stability-and-limits": "user-guide/time-and-pacing/#three-clocks",
      "what-it-is": "user-guide/time-and-pacing/#three-clocks",
      "logical-start-time": "user-guide/time-and-pacing/clocks-and-pacing/#logical-start-time",
      "time-zone": "user-guide/time-and-pacing/clocks-and-pacing/#time-zone",
      "factor": "user-guide/time-and-pacing/clocks-and-pacing/#factor",
      "go-live": "user-guide/time-and-pacing/clocks-and-pacing/#go-live",
      "lag": "user-guide/time-and-pacing/clocks-and-pacing/#lag",
      "strict-pacing": "user-guide/time-and-pacing/clocks-and-pacing/#strict-pacing",
      "warm-up": "user-guide/time-and-pacing/run-length/#warm-up",
      "initial-time": "user-guide/time-and-pacing/run-length/#initial-time",
      "run-length": "user-guide/time-and-pacing/run-length/#end-after-a-time",
      "stop-early": "user-guide/time-and-pacing/run-length/#stop-early",
      "drain": "user-guide/time-and-pacing/run-length/#drain",
      "step-and-peek": "user-guide/time-and-pacing/drive-a-run/#step-and-peek",
      "run-in-segments": "user-guide/time-and-pacing/drive-a-run/#run-in-segments",
      "example-end-conditions": "user-guide/time-and-pacing/run-length/#example-end-conditions"
    },
    "user-guide/results/experiments/": {
      "run-it": "user-guide/results/experiments/#run-an-experiment",
      "same-customers-for-everyone": "user-guide/results/experiments/#common-random-numbers",
      "search-for-the-best-setting": "user-guide/results/search-and-calibrate/#search-for-the-best-setting",
      "fit-a-model-to-observed-values": "user-guide/results/search-and-calibrate/#fit-a-model-to-observed-values",
      "pairing-and-random-streams": "user-guide/results/experiments/#common-random-numbers",
      "how-it-works": "user-guide/results/experiments/#common-random-numbers",
      "stability-and-limits": "user-guide/results/experiments/#all-settings",
      "reading-the-results": "user-guide/results/experiments/#run-an-experiment",
      "compare-designs": "user-guide/results/experiment-results/#compare-designs",
      "check-results": "user-guide/results/experiment-results/#check-results",
      "compare-with-observed-values": "user-guide/results/experiment-results/#compare-with-observed-values",
      "files": "user-guide/results/experiment-results/#files",
      "read-the-report": "user-guide/results/experiment-results/#read-the-report"
    },
    "user-guide/model-parts/task-flow/": {
      "always-the-same-next-task": "user-guide/model-parts/task-flow/#fixed-next-task",
      "choose-by-a-rule": "user-guide/model-parts/task-flow/#route-by-a-condition",
      "choose-at-random": "user-guide/model-parts/task-flow/#route-at-random",
      "properties-of-an-order": "user-guide/model-parts/task-flow/#attributes-of-an-entity",
      "follow-one-order": "user-guide/model-parts/task-flow/#trace-one-entity",
      "read-what-the-task-before-did": "user-guide/model-parts/task-flow/#read-the-previous-task",
      "good-to-know": "user-guide/model-parts/task-flow/#rules-and-limits",
      "record-key-and-fields": "user-guide/model-parts/values-and-records/#record-keys",
      "values-a-task-draws": "user-guide/model-parts/values-and-records/#draw-a-value-once-and-use-it-again",
      "read-earlier-records": "user-guide/model-parts/values-and-records/#use-a-value-from-an-earlier-record",
      "carry-values-and-switch-arrivals": "user-guide/model-parts/values-and-records/#pass-a-value-to-later-tasks",
      "choose-the-next-task": "user-guide/model-parts/task-flow/#route-by-a-condition",
      "weights": "user-guide/model-parts/task-flow/#route-at-random",
      "attributes": "user-guide/model-parts/task-flow/#attributes-of-an-entity",
      "upstream": "user-guide/model-parts/task-flow/#read-the-previous-task",
      "how-it-works": "reference/expressions/#names",
      "stability-and-limits": "user-guide/model-parts/task-flow/#rules-and-limits",
      "entity-key": "user-guide/model-parts/values-and-records/#record-keys"
    },
    "user-guide/model-parts/arrivals-and-services/": {
      "which-distribution": "user-guide/model-parts/arrivals-and-services/#choose-a-distribution",
      "mistakes-desflow-finds": "user-guide/model-parts/arrivals-and-services/#validation",
      "start-entities": "user-guide/model-parts/start-entities/#ways-to-start-entities",
      "how-to-use-it": "user-guide/model-parts/arrivals-and-services/#choose-a-distribution",
      "how-it-works": "user-guide/model-parts/arrivals-and-services/#each-distribution-has-its-own-random-numbers",
      "seeding": "user-guide/model-parts/arrivals-and-services/#repeat-a-run",
      "durations": "user-guide/model-parts/arrivals-and-services/#write-times-as-durations",
      "under-live-changes": "user-guide/model-parts/arrivals-and-services/#change-the-times-during-a-run",
      "stability-and-limits": "user-guide/model-parts/arrivals-and-services/#validation",
      "exponential": "reference/distributions/#exponential",
      "normal": "reference/distributions/#normal",
      "truncated-normal": "reference/distributions/#truncated_normal",
      "lognormal": "reference/distributions/#lognormal",
      "constant": "reference/distributions/#constant",
      "uniform": "reference/distributions/#uniform",
      "triangular": "reference/distributions/#triangular",
      "gamma": "reference/distributions/#gamma",
      "weibull": "reference/distributions/#weibull",
      "empirical": "reference/distributions/#empirical"
    },
    "reference/api/": {
      "desflow.core.context.SimulationContext": "reference/api/model/#desflow.SimulationContext",
      "desflow.core.signals.Signal": "reference/api/model/#desflow.Signal",
      "desflow.core.signals.SignalFailed": "reference/api/model/#desflow.SignalFailed",
      "desflow.core.task.TaskFailed": "reference/api/model/#desflow.TaskFailed",
      "desflow.core.task.NO_RECORD": "reference/api/model/#desflow.NO_RECORD",
      "desflow.models.flow.Entity": "reference/api/model/#desflow.Entity",
      "desflow.models.flow.Upstream": "reference/api/model/#desflow.Upstream",
      "desflow.core.flow.Router": "reference/api/model/#desflow.Router",
      "desflow.core.flow.Transfer": "reference/api/model/#desflow.Transfer",
      "desflow.loading.load_context": "reference/api/model/#desflow.load_context",
      "desflow.blueprint.build.Preview": "reference/api/model/#desflow.blueprint.Preview",
      "desflow.blueprint.loader.BlueprintError": "reference/api/model/#desflow.blueprint.BlueprintError",
      "desflow.analysis.runner.replicate": "reference/api/studies/#desflow.replicate",
      "desflow.analysis.runner.Replications": "reference/api/studies/#desflow.Replications",
      "desflow.analysis.models.LowLevelModel": "reference/api/studies/#desflow.LowLevelModel",
      "desflow.analysis.intervals.interval": "reference/api/studies/#desflow.analysis.interval",
      "desflow.analysis.intervals.Interval": "reference/api/studies/#desflow.analysis.Interval",
      "desflow.analysis.intervals.t_quantile": "reference/api/studies/#desflow.analysis.t_quantile",
      "desflow.analysis.runner.run_experiment": "reference/api/studies/#desflow.run_experiment",
      "desflow.analysis.spec.ExperimentSpec": "reference/api/studies/#desflow.ExperimentSpec",
      "desflow.analysis.spec.load_experiment": "reference/api/studies/#desflow.analysis.load_experiment",
      "desflow.analysis.results.ExperimentResult": "reference/api/studies/#desflow.ExperimentResult",
      "desflow.analysis.results.CheckFailed": "reference/api/studies/#desflow.CheckFailed",
      "desflow.analysis.fit.fit_column": "reference/api/studies/#desflow.fit_column",
      "desflow.analysis.fit.FitResult": "reference/api/studies/#desflow.FitResult",
      "desflow.analysis.fit.Candidate": "reference/api/studies/#desflow.analysis.Candidate",
      "desflow.explain.models.Explanation": "reference/api/explain/#desflow.explain.Explanation",
      "desflow.explain.graph.build_graph": "reference/api/explain/#desflow.explain.build_graph",
      "desflow.explain.analysis.analyze": "reference/api/explain/#desflow.explain.analyze",
      "desflow.explain.render.render_terminal": "reference/api/explain/#desflow.explain.render_terminal",
      "desflow.explain.render.to_json": "reference/api/explain/#desflow.explain.to_json",
      "desflow.core.environment.DynamicRealtimeEnvironment": "reference/api/environment/#desflow.DynamicRealtimeEnvironment",
      "desflow.core.registry.SimulationRegistry": "reference/api/environment/#desflow.SimulationRegistry",
      "desflow.core.registry.ParamChange": "reference/api/environment/#desflow.ParamChange",
      "desflow.core.registry.ParamRejected": "reference/api/environment/#desflow.ParamRejected",
      "desflow.models.params.SimParameter": "reference/api/environment/#desflow.SimParameter",
      "desflow.models.params.CapacityConfig": "reference/api/environment/#desflow.CapacityConfig",
      "desflow.models.params.DistributionConfig": "reference/api/environment/#desflow.DistributionConfig",
      "desflow.models.params.ContainerConfig": "reference/api/environment/#desflow.ContainerConfig",
      "desflow.models.params.BreakdownConfig": "reference/api/environment/#desflow.BreakdownConfig",
      "desflow.models.schemas.TelemetryPayload": "reference/api/environment/#desflow.TelemetryPayload",
      "desflow.models.schemas.EventPayload": "reference/api/environment/#desflow.EventPayload",
      "desflow.models.schemas.LabelPayload": "reference/api/environment/#desflow.LabelPayload",
      "desflow.models.schemas.BaseStreamPayload": "reference/api/environment/#desflow.models.BaseStreamPayload",
      "desflow.core.sampler.Sampler": "reference/api/environment/#desflow.Sampler",
      "desflow.utils.time_to_seconds": "reference/api/environment/#desflow.time_to_seconds",
      "desflow.resources.resource.ResourceBase": "reference/api/resources/#desflow.ResourceBase",
      "desflow.resources.resource.DynamicResource": "reference/api/resources/#desflow.DynamicResource",
      "desflow.resources.container.ContainerBase": "reference/api/resources/#desflow.ContainerBase",
      "desflow.resources.container.DynamicContainer": "reference/api/resources/#desflow.DynamicContainer",
      "desflow.resources.store.StoreBase": "reference/api/resources/#desflow.StoreBase",
      "desflow.resources.store.DynamicStore": "reference/api/resources/#desflow.DynamicStore",
      "desflow.core.breakdowns.run_breakdowns": "reference/api/environment/#desflow.run_breakdowns",
      "desflow.core.scenario.run_scenario": "reference/api/environment/#desflow.run_scenario",
      "desflow.core.replay.read_trace": "reference/api/environment/#desflow.read_trace",
      "simulation-context": "reference/api/model/#simulation-context",
      "desflow.SimulationContext": "reference/api/model/#desflow.SimulationContext",
      "task-flow": "reference/api/model/#task-flow",
      "desflow.Signal": "reference/api/model/#desflow.Signal",
      "desflow.SignalFailed": "reference/api/model/#desflow.SignalFailed",
      "desflow.TaskFailed": "reference/api/model/#desflow.TaskFailed",
      "desflow.NO_RECORD": "reference/api/model/#desflow.NO_RECORD",
      "desflow.Entity": "reference/api/model/#desflow.Entity",
      "desflow.Upstream": "reference/api/model/#desflow.Upstream",
      "desflow.Router": "reference/api/model/#desflow.Router",
      "desflow.Transfer": "reference/api/model/#desflow.Transfer",
      "desflow.Expression": "reference/api/model/#desflow.Expression",
      "desflow.Scope": "reference/api/model/#desflow.Scope",
      "loading-a-model": "reference/api/model/#loading-a-model",
      "desflow.load_context": "reference/api/model/#desflow.load_context",
      "desflow.blueprint.build.build": "reference/api/model/#desflow.blueprint.build.build",
      "desflow.blueprint.Preview": "reference/api/model/#desflow.blueprint.Preview",
      "desflow.blueprint.preview_builder": "reference/api/model/#desflow.blueprint.preview_builder",
      "desflow.blueprint.check_model": "reference/api/model/#desflow.blueprint.check_model",
      "desflow.blueprint.ModelCheck": "reference/api/model/#desflow.blueprint.ModelCheck",
      "desflow.blueprint.Run": "reference/api/model/#desflow.blueprint.Run",
      "desflow.blueprint.RunSegment": "reference/api/model/#desflow.blueprint.RunSegment",
      "desflow.blueprint.SegmentEvery": "reference/api/model/#desflow.blueprint.SegmentEvery",
      "desflow.blueprint.Drain": "reference/api/model/#desflow.blueprint.Drain",
      "desflow.blueprint.BlueprintError": "reference/api/model/#desflow.blueprint.BlueprintError",
      "generated-values": "reference/api/values/#generated-values",
      "desflow.values.Template": "reference/api/values/#desflow.values.Template",
      "desflow.values.BoundPayload": "reference/api/values/#desflow.values.BoundPayload",
      "desflow.values.generator": "reference/api/values/#desflow.values.generator",
      "desflow.values.ValueGenerationError": "reference/api/values/#desflow.values.ValueGenerationError",
      "desflow.values.ValueRuntime": "reference/api/values/#desflow.values.ValueRuntime",
      "desflow.values.Aggregate": "reference/api/values/#desflow.values.Aggregate",
      "desflow.values.Fake": "reference/api/values/#desflow.values.Fake",
      "desflow.values.HistogramBin": "reference/api/values/#desflow.values.HistogramBin",
      "desflow.values.Lookup": "reference/api/values/#desflow.values.Lookup",
      "desflow.values.Previous": "reference/api/values/#desflow.values.Previous",
      "desflow.values.Row": "reference/api/values/#desflow.values.Row",
      "replications": "reference/api/studies/#replications",
      "desflow.replicate": "reference/api/studies/#desflow.replicate",
      "desflow.Replications": "reference/api/studies/#desflow.Replications",
      "desflow.analysis.find_warmup": "reference/api/studies/#desflow.analysis.find_warmup",
      "desflow.analysis.Warmup": "reference/api/studies/#desflow.analysis.Warmup",
      "desflow.LowLevelModel": "reference/api/studies/#desflow.LowLevelModel",
      "desflow.analysis.interval": "reference/api/studies/#desflow.analysis.interval",
      "desflow.analysis.Interval": "reference/api/studies/#desflow.analysis.Interval",
      "desflow.analysis.t_quantile": "reference/api/studies/#desflow.analysis.t_quantile",
      "experiments": "reference/api/studies/#experiments",
      "desflow.run_experiment": "reference/api/studies/#desflow.run_experiment",
      "desflow.ExperimentSpec": "reference/api/studies/#desflow.ExperimentSpec",
      "desflow.analysis.Check": "reference/api/studies/#desflow.Check",
      "desflow.analysis.Compare": "reference/api/studies/#desflow.Compare",
      "desflow.analysis.Observed": "reference/api/studies/#desflow.Observed",
      "desflow.analysis.Precision": "reference/api/studies/#desflow.Precision",
      "desflow.analysis.Search": "reference/api/studies/#desflow.Search",
      "desflow.analysis.Control": "reference/api/studies/#desflow.Control",
      "desflow.analysis.Range": "reference/api/studies/#desflow.Range",
      "desflow.analysis.load_experiment": "reference/api/studies/#desflow.analysis.load_experiment",
      "desflow.analysis.SourceMap": "reference/api/studies/#desflow.analysis.SourceMap",
      "desflow.ExperimentResult": "reference/api/studies/#desflow.ExperimentResult",
      "desflow.analysis.SearchResult": "reference/api/studies/#desflow.analysis.SearchResult",
      "desflow.analysis.Design": "reference/api/studies/#desflow.analysis.Design",
      "desflow.analysis.RunResult": "reference/api/studies/#desflow.analysis.RunResult",
      "desflow.CheckFailed": "reference/api/studies/#desflow.CheckFailed",
      "input-fitting": "reference/api/studies/#input-fitting",
      "desflow.fit_column": "reference/api/studies/#desflow.fit_column",
      "desflow.FitResult": "reference/api/studies/#desflow.FitResult",
      "desflow.analysis.Candidate": "reference/api/studies/#desflow.analysis.Candidate",
      "desflow.analysis.read_column": "reference/api/studies/#desflow.analysis.read_column",
      "explaining-a-model": "reference/api/explain/#explain-functions",
      "desflow.explain.Explanation": "reference/api/explain/#desflow.explain.Explanation",
      "desflow.explain.build_graph": "reference/api/explain/#desflow.explain.build_graph",
      "desflow.explain.Graph": "reference/api/explain/#desflow.explain.Graph",
      "desflow.explain.Node": "reference/api/explain/#desflow.explain.Node",
      "desflow.explain.Edge": "reference/api/explain/#desflow.explain.Edge",
      "desflow.explain.ArrivalResult": "reference/api/explain/#desflow.explain.ArrivalResult",
      "desflow.explain.CapacityRow": "reference/api/explain/#desflow.explain.CapacityRow",
      "desflow.explain.Comparison": "reference/api/explain/#desflow.explain.Comparison",
      "desflow.explain.Hint": "reference/api/explain/#desflow.explain.Hint",
      "desflow.explain.HolderResult": "reference/api/explain/#desflow.explain.HolderResult",
      "desflow.explain.Interval": "reference/api/explain/#desflow.explain.Interval",
      "desflow.explain.IntervalLoad": "reference/api/explain/#desflow.explain.IntervalLoad",
      "desflow.explain.ResourceResult": "reference/api/explain/#desflow.explain.ResourceResult",
      "desflow.explain.RunLoad": "reference/api/explain/#desflow.explain.RunLoad",
      "desflow.explain.TaskResult": "reference/api/explain/#desflow.explain.TaskResult",
      "desflow.explain.Verification": "reference/api/explain/#desflow.explain.Verification",
      "desflow.explain.analyze": "reference/api/explain/#desflow.explain.analyze",
      "desflow.explain.verify.verify": "reference/api/explain/#desflow.explain.verify.verify",
      "desflow.explain.render_terminal": "reference/api/explain/#desflow.explain.render_terminal",
      "desflow.explain.to_json": "reference/api/explain/#desflow.explain.to_json",
      "environment": "reference/api/environment/#environment_1",
      "desflow.DynamicRealtimeEnvironment": "reference/api/environment/#desflow.DynamicRealtimeEnvironment",
      "registry-and-parameters": "reference/api/environment/#registry-and-parameters",
      "desflow.SimulationRegistry": "reference/api/environment/#desflow.SimulationRegistry",
      "desflow.DynamicValue": "reference/api/environment/#desflow.DynamicValue",
      "desflow.ParamChange": "reference/api/environment/#desflow.ParamChange",
      "desflow.ParamRejected": "reference/api/environment/#desflow.ParamRejected",
      "desflow.SimParameter": "reference/api/environment/#desflow.SimParameter",
      "desflow.CapacityConfig": "reference/api/environment/#desflow.CapacityConfig",
      "desflow.Unit": "reference/api/environment/#desflow.Unit",
      "desflow.DistributionConfig": "reference/api/environment/#desflow.DistributionConfig",
      "desflow.ContainerConfig": "reference/api/environment/#desflow.ContainerConfig",
      "desflow.BreakdownConfig": "reference/api/environment/#desflow.BreakdownConfig",
      "desflow.IncidentConfig": "reference/api/environment/#desflow.IncidentConfig",
      "data-payloads": "reference/api/environment/#data-payloads",
      "desflow.TelemetryPayload": "reference/api/environment/#desflow.TelemetryPayload",
      "desflow.EventPayload": "reference/api/environment/#desflow.EventPayload",
      "desflow.LabelPayload": "reference/api/environment/#desflow.LabelPayload",
      "desflow.models.BaseStreamPayload": "reference/api/environment/#desflow.models.BaseStreamPayload",
      "breakdowns-schedules-and-replay": "reference/api/environment/#breakdowns-schedules-and-replay",
      "desflow.run_breakdowns": "reference/api/environment/#desflow.run_breakdowns",
      "desflow.run_incident": "reference/api/environment/#desflow.run_incident",
      "desflow.run_scenario": "reference/api/environment/#desflow.run_scenario",
      "desflow.read_trace": "reference/api/environment/#desflow.read_trace",
      "desflow.replay_rows": "reference/api/environment/#desflow.replay_rows",
      "desflow.Row": "reference/api/environment/#desflow.Row",
      "utilities": "reference/api/environment/#utilities",
      "desflow.Sampler": "reference/api/environment/#desflow.Sampler",
      "desflow.time_to_seconds": "reference/api/environment/#desflow.time_to_seconds",
      "resources": "reference/api/resources/#resource-classes",
      "desflow.ResourceBase": "reference/api/resources/#desflow.ResourceBase",
      "desflow.DynamicResource": "reference/api/resources/#desflow.DynamicResource",
      "desflow.UnitResource": "reference/api/resources/#desflow.UnitResource",
      "desflow.ContainerBase": "reference/api/resources/#desflow.ContainerBase",
      "desflow.DynamicContainer": "reference/api/resources/#desflow.DynamicContainer",
      "desflow.StoreBase": "reference/api/resources/#desflow.StoreBase",
      "desflow.DynamicStore": "reference/api/resources/#desflow.DynamicStore",
      "desflow.resources.DynamicResourceRequest": "reference/api/resources/#desflow.resources.DynamicResourceRequest",
      "desflow.resources.DynamicRelease": "reference/api/resources/#desflow.resources.DynamicRelease",
      "desflow.resources.ResourceUnit": "reference/api/resources/#desflow.resources.ResourceUnit",
      "desflow.resources.PreemptRule": "reference/api/resources/#desflow.resources.PreemptRule",
      "desflow.resources.QueueFull": "reference/api/resources/#desflow.resources.QueueFull",
      "desflow.resources.DynamicContainerPut": "reference/api/resources/#desflow.resources.DynamicContainerPut",
      "desflow.resources.DynamicContainerGet": "reference/api/resources/#desflow.resources.DynamicContainerGet",
      "desflow.resources.DynamicStorePut": "reference/api/resources/#desflow.resources.DynamicStorePut",
      "desflow.resources.DynamicStoreGet": "reference/api/resources/#desflow.resources.DynamicStoreGet",
      "desflow.resources.DynamicFilterStoreGet": "reference/api/resources/#desflow.resources.DynamicFilterStoreGet",
      "connectors-egress": "reference/api/connectors/#connectors-egress",
      "desflow.connectors.egress.base.BaseEgress": "reference/api/connectors/#desflow.connectors.egress.base.BaseEgress",
      "desflow.connectors.egress.kafka.KafkaEgress": "reference/api/connectors/#desflow.connectors.egress.kafka.KafkaEgress",
      "desflow.connectors.egress.local.ConsoleEgress": "reference/api/connectors/#desflow.connectors.egress.local.ConsoleEgress",
      "desflow.connectors.egress.postgres.PostgresEgress": "reference/api/connectors/#desflow.connectors.egress.postgres.PostgresEgress",
      "desflow.connectors.egress.redis.RedisEgress": "reference/api/connectors/#desflow.connectors.egress.redis.RedisEgress",
      "desflow.connectors.egress.storage.JsonlStorageEgress": "reference/api/connectors/#desflow.connectors.egress.storage.JsonlStorageEgress",
      "desflow.connectors.egress.storage.ParquetStorageEgress": "reference/api/connectors/#desflow.connectors.egress.storage.ParquetStorageEgress",
      "desflow.connectors.egress.iceberg.IcebergStorageEgress": "reference/api/connectors/#desflow.connectors.egress.iceberg.IcebergStorageEgress",
      "desflow.connectors.egress.memory.InMemoryEgress": "reference/api/connectors/#desflow.connectors.egress.memory.InMemoryEgress",
      "desflow.connectors.egress.http.HttpEgress": "reference/api/connectors/#desflow.connectors.egress.http.HttpEgress",
      "desflow.connectors.egress.otlp.OtlpEgress": "reference/api/connectors/#desflow.connectors.egress.otlp.OtlpEgress",
      "desflow.SinkFaults": "reference/api/connectors/#desflow.SinkFaults",
      "serializers": "reference/api/connectors/#serializers",
      "desflow.connectors.egress.kafka.MessageSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.MessageSerializer",
      "desflow.connectors.egress.kafka.JsonSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.JsonSerializer",
      "desflow.connectors.egress.kafka.ConfluentAvroSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.ConfluentAvroSerializer",
      "desflow.connectors.egress.kafka.GlueAvroSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.GlueAvroSerializer",
      "desflow.connectors.egress.kafka.ConfluentJsonSchemaSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.ConfluentJsonSchemaSerializer",
      "desflow.connectors.egress.kafka.ConfluentProtobufSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.ConfluentProtobufSerializer",
      "desflow.connectors.egress.kafka.GlueJsonSchemaSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.GlueJsonSchemaSerializer",
      "desflow.connectors.egress.kafka.GlueProtobufSerializer": "reference/api/connectors/#desflow.connectors.egress.kafka.GlueProtobufSerializer",
      "desflow.connectors.egress.kafka.SchemaRegistryError": "reference/api/connectors/#desflow.connectors.egress.kafka.SchemaRegistryError",
      "desflow.connectors.egress.kafka.SerializationError": "reference/api/connectors/#desflow.connectors.egress.kafka.SerializationError",
      "connectors-ingress": "reference/api/connectors/#connectors-ingress",
      "desflow.connectors.ingress.base.BaseIngress": "reference/api/connectors/#desflow.connectors.ingress.base.BaseIngress",
      "desflow.connectors.ingress.file.FileIngress": "reference/api/connectors/#desflow.connectors.ingress.file.FileIngress",
      "desflow.connectors.ingress.kafka.KafkaIngress": "reference/api/connectors/#desflow.connectors.ingress.kafka.KafkaIngress",
      "desflow.connectors.ingress.local.LocalIngress": "reference/api/connectors/#desflow.connectors.ingress.local.LocalIngress",
      "desflow.connectors.ingress.postgres.PostgresIngress": "reference/api/connectors/#desflow.connectors.ingress.postgres.PostgresIngress",
      "desflow.connectors.ingress.redis.RedisIngress": "reference/api/connectors/#desflow.connectors.ingress.redis.RedisIngress",
      "deserializers": "reference/api/connectors/#deserializers",
      "desflow.connectors.ingress.kafka.MessageDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.MessageDeserializer",
      "desflow.connectors.ingress.kafka.JsonDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.JsonDeserializer",
      "desflow.connectors.ingress.kafka.ConfluentAvroDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.ConfluentAvroDeserializer",
      "desflow.connectors.ingress.kafka.GlueAvroDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.GlueAvroDeserializer",
      "desflow.connectors.ingress.kafka.ConfluentJsonSchemaDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.ConfluentJsonSchemaDeserializer",
      "desflow.connectors.ingress.kafka.ConfluentProtobufDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.ConfluentProtobufDeserializer",
      "desflow.connectors.ingress.kafka.GlueJsonSchemaDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.GlueJsonSchemaDeserializer",
      "desflow.connectors.ingress.kafka.GlueProtobufDeserializer": "reference/api/connectors/#desflow.connectors.ingress.kafka.GlueProtobufDeserializer",
      "connectors-decisions": "reference/api/connectors/#connectors-decisions",
      "desflow.connectors.decisions.base.BaseDecisions": "reference/api/connectors/#desflow.connectors.decisions.base.BaseDecisions",
      "desflow.connectors.decisions.python.PythonDecisions": "reference/api/connectors/#desflow.connectors.decisions.python.PythonDecisions",
      "desflow.connectors.decisions.kafka.KafkaDecisions": "reference/api/connectors/#desflow.connectors.decisions.kafka.KafkaDecisions",
      "desflow.DecisionLog": "reference/api/connectors/#desflow.DecisionLog",
      "admin-and-infrastructure": "reference/api/connectors/#admin-and-infrastructure",
      "desflow.connectors.admin.kafka.KafkaAdminConnector": "reference/api/connectors/#desflow.connectors.admin.kafka.KafkaAdminConnector",
      "simulation-server": "reference/api/server/#server-classes",
      "desflow.server.SecretStore": "reference/api/server/#desflow.server.SecretStore",
      "desflow.server.SecretRequest": "reference/api/server/#desflow.server.SecretRequest",
      "desflow.server.SecretInfo": "reference/api/server/#desflow.server.SecretInfo"
    },
    "learn/first-model/end-conditions/": {
      "close-the-doors-then-finish": "learn/first-model/end-conditions/#drain-the-shop",
      "count-who-is-left": "learn/first-model/end-conditions/#count-the-open-orders",
      "compare-the-two": "learn/first-model/end-conditions/#compare-both-end-conditions",
      "see-it-coming": "learn/first-model/end-conditions/#estimate-the-drain-time",
      "count-who-is-still-there": "learn/first-model/end-conditions/#count-the-open-orders"
    },
    "learn/first-model/measuring-a-run/": {
      "switch-on-statistics": "learn/first-model/measuring-a-run/#turn-on-statistics",
      "why-the-average-is-exact": "learn/first-model/measuring-a-run/#time-averages",
      "check-that-the-numbers-agree": "learn/first-model/measuring-a-run/#check-with-littles-law",
      "counts-and-averages-over-time": "learn/first-model/measuring-a-run/#time-averages",
      "wait-and-service": "learn/first-model/measuring-a-run/#check-with-littles-law"
    },
    "learn/running-live/live-changes/": {
      "record-the-jam": "learn/running-live/live-changes/#label-the-fault",
      "write-events-and-labels-apart": "learn/running-live/live-changes/#separate-events-and-labels",
      "compare-with-an-hour-without-the-jam": "learn/running-live/live-changes/#compare-with-a-run-without-the-fault",
      "waits-outlast-the-fault": "learn/running-live/live-changes/#recovery-after-the-fault",
      "send-it-live": "learn/running-live/live-changes/#run-in-real-time",
      "measure-against-a-baseline": "learn/running-live/live-changes/#compare-with-a-run-without-the-fault"
    },
    "learn/running-live/streaming-out/": {
      "know-when-the-files-are-complete": "learn/running-live/streaming-out/#wait-for-the-run-to-return"
    },
    "learn/shop-logic/competing-resources/": {
      "keep-the-picker": "learn/shop-logic/competing-resources/#hold-the-picker",
      "compare-the-two-ways": "learn/shop-logic/competing-resources/#compare-both-rules",
      "avoid-two-tasks-that-block-each-other": "learn/shop-logic/competing-resources/#avoid-deadlock",
      "one-order-of-acquisition": "learn/shop-logic/competing-resources/#avoid-deadlock",
      "hold-one-while-waiting-for-another": "learn/shop-logic/competing-resources/#hold-the-picker"
    },
    "learn/shop-logic/filtered-inventory/": {
      "put-shirts-on-the-shelf": "learn/shop-logic/filtered-inventory/#create-the-store",
      "take-a-shirt-of-the-right-size": "learn/shop-logic/filtered-inventory/#take-an-item-by-a-filter",
      "see-who-goes-without": "learn/shop-logic/filtered-inventory/#count-the-unserved-orders",
      "take-the-right-item": "learn/shop-logic/filtered-inventory/#take-an-item-by-a-filter",
      "one-shelf-of-items": "learn/shop-logic/filtered-inventory/#create-the-store"
    },
    "learn/shop-logic/priorities/": {
      "let-express-orders-go-first": "learn/shop-logic/priorities/#set-a-priority",
      "know-what-it-costs-in-a-busy-shop": "learn/shop-logic/priorities/#effect-on-standard-orders",
      "order-the-queue": "learn/shop-logic/priorities/#set-a-priority",
      "give-express-orders-priority": "learn/shop-logic/priorities/#set-a-priority",
      "starvation": "learn/shop-logic/priorities/#effect-on-standard-orders"
    },
    "learn/shop-logic/process-interaction/": {
      "let-the-courier-send-a-signal": "learn/shop-logic/process-interaction/#fire-the-signal",
      "wait-for-the-courier-or-the-limit": "learn/shop-logic/process-interaction/#wait-with-a-time-limit",
      "a-signal": "learn/shop-logic/process-interaction/#fire-the-signal",
      "wait-for-the-first-of-two": "learn/shop-logic/process-interaction/#wait-with-a-time-limit"
    },
    "learn/studies/checking-a-model/": {
      "push-to-the-extremes": "learn/studies/checking-a-model/#test-extreme-values",
      "check-it-against-theory": "learn/studies/checking-a-model/#check-against-theory",
      "compare-with-the-real-shop": "learn/studies/checking-a-model/#compare-with-observed-data",
      "keep-the-checks": "learn/studies/checking-a-model/#automate-the-checks",
      "littles-law": "learn/studies/checking-a-model/#check-against-theory",
      "queueing-formulas-with-explain": "learn/studies/checking-a-model/#check-against-theory",
      "test-the-sensitivity": "learn/studies/checking-a-model/#compare-with-observed-data",
      "run-the-checks": "learn/studies/checking-a-model/#automate-the-checks"
    },
    "learn/studies/comparing-designs/": {
      "say-what-the-answer-rests-on": "learn/studies/comparing-designs/#state-the-assumptions",
      "read-the-report": "learn/studies/comparing-designs/#check-the-answer"
    },
    "learn/studies/complete-model/": {
      "against-the-shop": "learn/studies/complete-model/#check-the-model",
      "against-theory": "learn/studies/complete-model/#check-the-model"
    },
    "learn/studies/parameter-sweeps/": {
      "what-to-sweep": "learn/studies/parameter-sweeps/#choose-the-parameters",
      "sweep-one-input": "learn/studies/parameter-sweeps/#try-several-rates"
    },
    "learn/what-is-des/": {
      "time-jumps-from-event-to-event": "learn/what-is-des/#events-and-the-clock",
      "orders-wait-for-what-they-need": "learn/what-is-des/#resources-and-queues",
      "each-run-leaves-records": "learn/what-is-des/#records-of-a-run",
      "some-questions-have-a-natural-end": "learn/what-is-des/#terminating-and-steady-state-systems",
      "build-one-yourself": "learn/what-is-des/#next-step",
      "from-model-to-records": "learn/what-is-des/#records-of-a-run",
      "terminating-or-steady-state": "learn/what-is-des/#terminating-and-steady-state-systems",
      "events-and-the-event-list": "learn/what-is-des/#events-and-the-clock",
      "entities-resources-and-queues": "learn/what-is-des/#resources-and-queues"
    },
    "how-to/analysis/check-against-theory/": {
      "verify-it": "how-to/analysis/check-against-theory/#verify-the-model",
      "when-the-formulas-do-not-apply": "how-to/analysis/check-against-theory/#limits-of-the-formulas",
      "read-a-difference": "how-to/analysis/check-against-theory/#check-the-result"
    },
    "how-to/tools/performance-tuning/": {
      "how-far-one-run-goes": "how-to/tools/performance-tuning/#limits-of-one-run",
      "measurements": "how-to/tools/performance-tuning/#steps"
    },
    "how-to/tools/yaml-advanced/": {
      "look-for-a-key-first": "how-to/tools/yaml-advanced/#check-for-a-yaml-key",
      "when-to-use-it": "how-to/tools/yaml-advanced/#check-for-a-yaml-key",
      "how-a-reference-is-resolved": "how-to/tools/yaml-advanced/#steps"
    },
    "server/settings/": {
      "settings": "server/settings/#server-variables",
      "who-can-upload-can-run-code": "server/team-access-and-workers/#access-from-other-machines",
      "one-login-no-roles": "server/team-access-and-workers/#shared-login",
      "serve-other-machines": "server/team-access-and-workers/#access-from-other-machines",
      "add-single-sign-on": "server/team-access-and-workers/#https-and-single-sign-on",
      "let-a-web-site-use-the-rest-api": "server/api/#send-a-request",
      "serve-without-a-login": "server/settings/#server-variables",
      "get-a-notice-when-a-run-fails": "server/backup-upgrade-monitoring/#failure-notification",
      "read-the-servers-log": "server/backup-upgrade-monitoring/#server-log",
      "check-that-the-server-works": "server/backup-upgrade-monitoring/#health-check"
    },
    "server/team-access-and-workers/": {
      "let-your-team-in": "server/team-access-and-workers/#access-from-other-machines",
      "one-login-for-everybody": "server/team-access-and-workers/#shared-login",
      "keep-the-state-in-postgresql": "server/team-access-and-workers/#state-in-postgresql",
      "when-a-part-stops": "server/team-access-and-workers/#failures-and-restarts",
      "choose-a-setup": "server/#choose-a-setup",
      "keep-the-state-in-sqlite": "server/backup-upgrade-monitoring/#sqlite",
      "start-all-of-it-with-docker-compose": "server/docker/#start-with-docker-compose",
      "move-to-a-new-version": "server/backup-upgrade-monitoring/#upgrade"
    },
    "server/backup-upgrade-monitoring/": {
      "move-to-a-new-version": "server/backup-upgrade-monitoring/#upgrade",
      "check-that-the-server-works": "server/backup-upgrade-monitoring/#health-check",
      "get-a-notice-when-a-run-fails": "server/backup-upgrade-monitoring/#failure-notification",
      "read-the-servers-log": "server/backup-upgrade-monitoring/#server-log",
      "watch-the-server-in-grafana": "server/backup-upgrade-monitoring/#metrics-in-grafana",
      "see-them-in-grafana": "server/backup-upgrade-monitoring/#grafana-dashboard",
      "get-an-alert-when-a-run-fails": "server/backup-upgrade-monitoring/#alert-rule",
      "metrics": "reference/records-and-telemetry/#server-metrics",
      "traces-of-the-entities": "server/backup-upgrade-monitoring/#alert-rule"
    },
    "server/docker/": {
      "start-the-server": "server/docker/#start-one-container",
      "move-to-a-new-version": "server/backup-upgrade-monitoring/#upgrade"
    },
    "how-to/analysis/analyse-the-event-log/": {
      "read-them-back": "how-to/analysis/analyse-the-event-log/#read-the-events"
    },
    "how-to/records-and-kafka/avro-and-pydantic/": {
      "or-write-the-schema-by-hand": "how-to/records-and-kafka/avro-and-pydantic/#use-an-existing-schema"
    },
    "how-to/storage-and-tables/cloud-storage/": {
      "what-is-in-a-row": "how-to/storage-and-tables/cloud-storage/#row-format",
      "read-the-files-back": "how-to/storage-and-tables/cloud-storage/#read-the-files"
    },
    "how-to/storage-and-tables/iceberg-tables/": {
      "read-the-table-back": "how-to/storage-and-tables/iceberg-tables/#read-the-table"
    },
    "user-guide/writing-a-model/which-form/": {
      "you-need-data-not-a-process": "user-guide/writing-a-model/which-form/#data-without-a-process",
      "you-want-one-yaml-file": "user-guide/writing-a-model/which-form/#one-yaml-file-for-the-whole-model",
      "you-start-from-an-event-log": "user-guide/writing-a-model/which-form/#a-model-from-an-event-log",
      "you-rank-or-score-things": "user-guide/writing-a-model/which-form/#ranking-and-scoring",
      "you-need-a-loop-and-work-out-where-it-ends": "user-guide/writing-a-model/which-form/#loops-with-a-calculated-end",
      "you-need-more-than-the-last-value": "user-guide/writing-a-model/which-form/#more-than-the-last-value",
      "your-rules-keep-growing": "user-guide/writing-a-model/which-form/#rules-that-grow-in-number"
    }
  };
  function base() {
    try {
      var config = JSON.parse(document.getElementById("__config").textContent);
      return new URL(config.base + "/", window.location.href).pathname;
    } catch (error) {
      return "/";
    }
  }
  var path = window.location.pathname;
  var root = base();
  if (path.indexOf(root) !== 0 || !window.location.hash) {
    return;
  }
  var page = path.slice(root.length).replace(/index\.html$/, "");
  var anchor = decodeURIComponent(window.location.hash.slice(1));
  var anchors = MOVED[page];
  if (!anchors || document.getElementById(anchor)) {
    return;
  }
  var target = anchors[anchor];
  if (!target) {
    // A member anchor (`<old id>.<member>`) follows the entry it belongs to: the
    // longest old id that the hash starts with, followed by a dot.
    var best = "";
    Object.keys(anchors).forEach(function (key) {
      if (anchor.indexOf(key + ".") === 0 && key.length > best.length) {
        best = key;
      }
    });
    if (best) {
      var moved = anchors[best];
      target = moved + anchor.slice(best.length);
    }
  }
  if (target) {
    window.location.replace(root + target);
  }
})();
