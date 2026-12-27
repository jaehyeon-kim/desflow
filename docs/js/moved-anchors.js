// Sends a visitor who opens an old section link to the page the section moved to.
// The redirects plugin works per page and cannot see a hash, so a link such as
// user-guide/resources/#breakdowns would stay on the page that no longer holds it.
// The script acts only when the hash names no element on the page.
(function () {
  var MOVED = {
    "cli/": {
      "desflow-check": "cli/check/#desflow-check",
      "desflow-clean": "cli/clean/#desflow-clean",
      "desflow-compare": "cli/compare/#desflow-compare",
      "desflow-discover": "cli/discover/#desflow-discover",
      "desflow-dist": "cli/dist/#desflow-dist",
      "desflow-examples": "cli/examples/#desflow-examples",
      "desflow-examples-get": "cli/examples-get/#desflow-examples-get",
      "desflow-examples-list": "cli/examples-list/#desflow-examples-list",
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
      "get-an-example": "cli/examples-get/#desflow-examples-get",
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
      "how-to-use-it": "cli/#from-a-file-to-an-answer",
      "stability-and-limits": "cli/#exit-codes"
    },
    "how-to/modelling/wait-for-one-or-all/": {
      "park-a-task-until-another-resumes-it": "user-guide/tasks-and-processes/advanced-waiting/#park-a-task-until-another-resumes-it",
      "wait-for-a-computed-number-of-branches": "user-guide/tasks-and-processes/advanced-waiting/#wait-for-a-computed-number-of-branches"
    },
    "user-guide/writing-a-model/best-practices/": {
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
      "low-level-forms-of-the-keys": "reference/python-rules/#low-level-forms-of-the-keys",
      "read-a-value-an-expression-and-a-trace": "reference/python-rules/#read-a-value-an-expression-and-a-trace",
      "how-it-works": "user-guide/writing-a-model/low-level-api/#six-steps",
      "stability-and-limits": "reference/python-rules/#low-level-checks",
      "what-it-is": "user-guide/writing-a-model/low-level-api/#six-steps",
      "how-to-use-it": "user-guide/writing-a-model/low-level-api/#set-up-the-shop",
      "start-the-processes-and-run": "user-guide/writing-a-model/low-level-api/#start-and-run"
    },
    "user-guide/writing-a-model/builder-api/": {
      "arguments-for-the-keys-of-a-blueprint": "reference/python-rules/#builder-arguments-by-call",
      "how-it-works": "user-guide/writing-a-model/builder-api/#first-describe-then-run",
      "stability-and-limits": "reference/python-rules/#what-the-builder-refuses",
      "what-it-is": "user-guide/writing-a-model/builder-api/#first-describe-then-run",
      "how-to-use-it": "user-guide/writing-a-model/builder-api/#write-the-model"
    },
    "user-guide/writing-a-model/": {
      "what-it-is": "user-guide/writing-a-model/#why-you-can-change-your-mind",
      "how-to-use-it": "user-guide/writing-a-model/#which-to-choose",
      "how-it-works": "user-guide/writing-a-model/#why-you-can-change-your-mind"
    },
    "server/test-an-agent/": {
      "train-an-agent-with-openenv": "server/openenv/#start-the-environment"
    },
    "user-guide/live-runs-and-connectors/delivery-faults/": {
      "how-it-works": "user-guide/live-runs-and-connectors/delivery-faults/#good-to-know",
      "stability-and-limits": "user-guide/live-runs-and-connectors/delivery-faults/#good-to-know"
    },
    "user-guide/live-runs-and-connectors/egress/": {
      "when-a-sink-is-slow": "user-guide/live-runs-and-connectors/egress/#when-a-sink-is-slow-or-breaks",
      "kafka": "user-guide/live-runs-and-connectors/message-sinks/#kafka",
      "redis": "user-guide/live-runs-and-connectors/message-sinks/#redis",
      "http": "user-guide/live-runs-and-connectors/service-sinks/#http",
      "opentelemetry": "user-guide/live-runs-and-connectors/service-sinks/#opentelemetry",
      "parquet-and-json-lines": "how-to/storage-and-tables/cloud-storage/#choose-the-store",
      "iceberg": "how-to/storage-and-tables/iceberg-tables/#choose-the-catalog",
      "postgresql": "user-guide/live-runs-and-connectors/message-sinks/#postgresql",
      "in-memory": "how-to/storage-and-tables/keep-records-in-memory/#add-the-sink",
      "how-it-works": "user-guide/live-runs-and-connectors/egress/#when-a-sink-is-slow-or-breaks",
      "stability-and-limits": "user-guide/live-runs-and-connectors/egress/#when-a-sink-is-slow-or-breaks",
      "what-it-is": "user-guide/live-runs-and-connectors/egress/#which-sink",
      "egress-batching-and-delivery": "user-guide/live-runs-and-connectors/egress/#batch-size-and-flush-interval"
    },
    "user-guide/live-runs-and-connectors/ingress/": {
      "how-it-works": "user-guide/live-runs-and-connectors/ingress/#when-a-change-lands",
      "stability-and-limits": "user-guide/live-runs-and-connectors/ingress/#when-a-message-is-wrong"
    },
    "user-guide/live-runs-and-connectors/": {
      "how-it-works": "user-guide/live-runs-and-connectors/#three-threads",
      "one-run-three-workers": "user-guide/live-runs-and-connectors/#three-threads",
      "threads": "user-guide/live-runs-and-connectors/#three-threads",
      "threads-and-queues": "user-guide/live-runs-and-connectors/#three-threads",
      "two-kinds-of-queue": "user-guide/live-runs-and-connectors/#three-threads",
      "processes-that-desflow-starts": "user-guide/live-runs-and-connectors/#three-threads",
      "processes-the-environment-starts": "user-guide/live-runs-and-connectors/#three-threads",
      "read-the-code": "user-guide/live-runs-and-connectors/#three-threads",
      "for-contributors": "user-guide/live-runs-and-connectors/#three-threads",
      "how-a-yaml-file-becomes-builder-calls": "user-guide/writing-a-model/#why-you-can-change-your-mind",
      "what-desflow-adds-to-simpy": "simpy/coming-from-simpy/#what-desflow-changes",
      "simpy-and-desflow": "simpy/coming-from-simpy/#what-desflow-changes",
      "what-a-low-level-script-uses": "simpy/coming-from-simpy/#what-desflow-changes",
      "one-run-from-start-to-end": "user-guide/time-and-pacing/drive-a-run/#what-run-does",
      "what-run-does": "user-guide/time-and-pacing/drive-a-run/#what-run-does",
      "what-the-environment-holds": "user-guide/time-and-pacing/drive-a-run/#what-run-does",
      "how-a-builder-script-becomes-a-run": "user-guide/time-and-pacing/drive-a-run/#what-run-does",
      "rules-of-the-simulation": "user-guide/time-and-pacing/#rules-of-the-simulation",
      "what-it-is": "user-guide/live-runs-and-connectors/#what-you-can-do",
      "how-to-use-it": "user-guide/live-runs-and-connectors/#what-you-can-do"
    },
    "user-guide/live-runs-and-connectors/live-parameters/": {
      "example-models-that-learn-outside": "user-guide/live-runs-and-connectors/outside-models/#write-the-model",
      "know-what-a-path-accepts": "user-guide/live-runs-and-connectors/live-parameters/#which-values-are-allowed",
      "script-an-experiment": "user-guide/live-runs-and-connectors/scenarios/#script-an-experiment",
      "repeat-a-step-every-day": "user-guide/live-runs-and-connectors/scenarios/#repeat-a-step-every-day",
      "random-incidents": "user-guide/live-runs-and-connectors/scenarios/#random-incidents",
      "record-what-a-change-was-for": "user-guide/live-runs-and-connectors/scenarios/#record-what-a-change-was-for",
      "how-it-works": "user-guide/live-runs-and-connectors/live-parameters/#how-a-value-gets-in",
      "under-live-changes": "user-guide/live-runs-and-connectors/live-parameters/#what-happens-then",
      "stability-and-limits": "user-guide/live-runs-and-connectors/live-parameters/#which-values-are-allowed"
    },
    "user-guide/results/experiment-results/": {
      "how-it-works": "user-guide/results/experiment-results/#compare-designs"
    },
    "user-guide/results/replications/": {
      "how-it-works": "user-guide/results/replications/#how-it-is-computed",
      "read-the-result": "user-guide/results/replications/#read-the-result-in-python",
      "stability-and-limits": "user-guide/results/replications/#all-options"
    },
    "user-guide/results/statistics/": {
      "how-it-works": "user-guide/results/what-statistics-count/#averages-over-time",
      "which-entities-a-count-covers": "user-guide/results/what-statistics-count/#which-orders-are-in-the-number",
      "stability-and-limits": "user-guide/results/statistics/#choose-a-level"
    },
    "user-guide/time-and-pacing/run-length/": {
      "run-length": "user-guide/time-and-pacing/run-length/#end-after-a-time",
      "run-length_1": "user-guide/time-and-pacing/run-length/#end-after-a-time",
      "start-with-open-work": "user-guide/time-and-pacing/open-work/#list-the-open-orders",
      "step-and-peek": "user-guide/time-and-pacing/drive-a-run/#step-and-peek",
      "run-in-segments": "user-guide/time-and-pacing/drive-a-run/#run-in-segments",
      "how-it-works": "user-guide/time-and-pacing/run-length/#two-things-at-the-same-moment"
    },
    "user-guide/time-and-pacing/clocks-and-pacing/": {
      "how-it-works": "user-guide/time-and-pacing/clocks-and-pacing/#go-live"
    },
    "user-guide/model-parts/event-logs/": {
      "prepare-the-log": "user-guide/model-parts/event-logs/#what-the-log-must-look-like",
      "read-a-log-from-another-system": "user-guide/model-parts/log-sources/#databases-tables-and-topics",
      "read-a-log-with-several-kinds-of-object": "user-guide/model-parts/log-sources/#orders-with-items-vans-with-orders",
      "discover-a-model": "user-guide/model-parts/event-logs/#write-a-model-from-the-log",
      "tune-and-score-the-model": "user-guide/model-parts/event-logs/#let-desflow-improve-the-model",
      "write-a-payload-without-a-log": "user-guide/model-parts/event-logs/#no-log-use-sample-records",
      "how-it-works": "user-guide/model-parts/how-discovery-works/#order-of-the-steps",
      "fields": "user-guide/model-parts/how-discovery-works/#fields",
      "tuning": "user-guide/model-parts/how-discovery-works/#tuning",
      "stability-and-limits": "user-guide/model-parts/event-logs/#good-to-know"
    },
    "user-guide/model-parts/input-fitting/": {
      "how-it-works": "user-guide/model-parts/input-fitting/#how-the-best-one-is-found",
      "how-the-best-is-chosen": "user-guide/model-parts/input-fitting/#how-the-best-one-is-found",
      "read-the-result": "user-guide/model-parts/input-fitting/#results-in-python",
      "outcomes": "user-guide/model-parts/input-fitting/#when-a-distribution-is-not-used",
      "load-the-settings": "user-guide/model-parts/input-fitting/#load-the-result",
      "stability-and-limits": "user-guide/model-parts/input-fitting/#can-you-trust-it"
    },
    "user-guide/model-parts/": {
      "what-it-is": "user-guide/model-parts/#all-parts-and-their-names",
      "how-to-use-it": "user-guide/model-parts/#find-what-happens-in-your-process",
      "how-it-works": "user-guide/time-and-pacing/drive-a-run/#what-run-does"
    },
    "user-guide/model-parts/stores-and-containers/": {
      "declare-them": "user-guide/model-parts/stores-and-containers/#declare-them",
      "rank-the-waiting-gets-and-puts": "user-guide/model-parts/advanced-stores/#who-is-served-first",
      "custom-store-and-container-types": "user-guide/model-parts/advanced-stores/#write-your-own-type",
      "registry-paths-readings-and-conditions": "user-guide/model-parts/advanced-stores/#ask-what-is-inside",
      "how-it-works": "user-guide/model-parts/stores-and-containers/#how-it-is-served",
      "under-live-changes": "user-guide/model-parts/stores-and-containers/#change-the-stock-during-a-run",
      "stability-and-limits": "user-guide/model-parts/stores-and-containers/#how-it-is-served",
      "example-fuel-dock": "user-guide/model-parts/advanced-stores/#example-loading-lane"
    },
    "user-guide/resources/custom-resource-types/": {
      "how-it-works": "user-guide/resources/custom-resource-types/#what-you-can-change",
      "how-to-use-it": "user-guide/resources/custom-resource-types/#write-your-own-resource"
    },
    "user-guide/resources/several-resources/": {
      "several-resources": "user-guide/resources/several-resources/#take-two-at-once-or-hand-one-on",
      "how-to-use-it": "user-guide/resources/several-resources/#take-two-at-once-or-hand-one-on",
      "how-it-works": "user-guide/resources/several-resources/#always-take-them-in-the-same-order"
    },
    "user-guide/resources/priority-and-preemption/": {
      "breakdowns": "how-to/modelling/breakdowns/#give-the-resource-a-breakdown",
      "how-it-works": "user-guide/resources/priority-and-preemption/#preemption"
    },
    "user-guide/model-parts/advanced-stores/": {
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
      "example-open-orders": "user-guide/time-and-pacing/open-work/#example-open-orders"
    },
    "user-guide/resources/units-and-queues/": {
      "named-units": "user-guide/resources/named-units/#speeds-and-working-hours",
      "skills": "user-guide/resources/named-units/#skills",
      "cancel-and-release": "user-guide/resources/units-and-queues/#how-a-unit-is-given-out",
      "make-a-family-of-resources": "user-guide/resources/units-and-queues/#several-resources-of-one-kind",
      "registry-paths-and-readings": "user-guide/resources/units-and-queues/#parameters-and-readings",
      "under-live-changes": "user-guide/resources/units-and-queues/#change-the-capacity-during-a-run",
      "how-it-works": "user-guide/resources/units-and-queues/#how-a-unit-is-given-out",
      "stability-and-limits": "user-guide/resources/units-and-queues/#change-the-capacity-during-a-run",
      "example-open-orders": "user-guide/time-and-pacing/open-work/#example-open-orders"
    },
    "user-guide/tasks-and-processes/decisions/": {
      "how-it-works": "user-guide/tasks-and-processes/decisions/#how-long-does-the-run-wait",
      "set-the-limits-of-a-source": "user-guide/tasks-and-processes/decisions/#how-long-does-the-run-wait",
      "stability-and-limits": "user-guide/tasks-and-processes/decisions/#good-to-know"
    },
    "user-guide/tasks-and-processes/processes/": {
      "how-it-works": "user-guide/tasks-and-processes/processes/#what-a-process-can-do",
      "stability-and-limits": "user-guide/tasks-and-processes/processes/#a-process"
    },
    "user-guide/tasks-and-processes/failures/": {
      "failures": "user-guide/tasks-and-processes/failures/#let-a-task-fail",
      "declare-a-failure": "user-guide/tasks-and-processes/failures/#let-a-task-fail",
      "handle-a-failure-nobody-handles": "user-guide/tasks-and-processes/failures/#when-nobody-handles-it",
      "how-it-works": "user-guide/tasks-and-processes/failures/#let-a-task-fail"
    },
    "user-guide/tasks-and-processes/signals-and-waiting/": {
      "wait-signals-and-child-flows": "user-guide/tasks-and-processes/signals-and-waiting/#what-can-a-task-wait-for",
      "one-shot-signals": "user-guide/tasks-and-processes/signals-and-waiting/#signals-that-happen-once-and-signals-that-repeat",
      "park-a-task-until-another-resumes-it": "user-guide/tasks-and-processes/advanced-waiting/#park-a-task-until-another-resumes-it",
      "wait-for-a-computed-number-of-branches": "user-guide/tasks-and-processes/advanced-waiting/#wait-for-a-computed-number-of-branches",
      "name-an-event-and-cancel-it": "user-guide/tasks-and-processes/advanced-waiting/#name-an-event-and-cancel-it",
      "pick-a-member-of-a-family": "user-guide/tasks-and-processes/advanced-waiting/#pick-a-member-of-a-family",
      "start-a-flow-without-waiting": "user-guide/tasks-and-processes/signals-and-waiting/#start-work-and-do-not-wait",
      "be-told-when-a-flow-ends": "user-guide/tasks-and-processes/actions-on-events/#be-told-when-a-flow-ends",
      "actions-when-an-event-happens": "user-guide/tasks-and-processes/actions-on-events/#do-something-when-a-task-ends",
      "stability-and-limits": "user-guide/tasks-and-processes/signals-and-waiting/#good-to-know",
      "how-it-works": "user-guide/tasks-and-processes/signals-and-waiting/#good-to-know"
    },
    "user-guide/tasks-and-processes/tasks/": {
      "what-run-does": "user-guide/time-and-pacing/drive-a-run/#what-run-does",
      "what-apptask-does": "user-guide/tasks-and-processes/tasks/#what-a-task-does-step-by-step",
      "stability-and-limits": "user-guide/tasks-and-processes/tasks/#what-a-task-does-step-by-step",
      "how-it-works": "user-guide/tasks-and-processes/tasks/#what-a-task-does-step-by-step"
    },
    "user-guide/model-parts/arrivals-from-data/": {
      "how-it-works": "user-guide/model-parts/arrivals-from-data/#rules-and-limits",
      "stability-and-limits": "user-guide/model-parts/arrivals-from-data/#rules-and-limits"
    },
    "user-guide/writing-a-model/blueprints/": {
      "names-an-expression-reads": "reference/expressions/#names",
      "how-it-works": "reference/blueprint-rules/#how-a-file-is-read",
      "generated-values": "user-guide/writing-a-model/blueprints/#values-that-change",
      "preview-the-records": "reference/blueprint-rules/#previews",
      "run-on-your-own-environment": "reference/blueprint-rules/#your-own-environment",
      "security": "user-guide/writing-a-model/blueprints/#add-python-where-you-need-it",
      "include-a-file": "user-guide/writing-a-model/blueprints/#split-a-long-file",
      "settings-per-environment": "user-guide/writing-a-model/blueprints/#use-one-file-in-several-places",
      "stability-and-limits": "user-guide/writing-a-model/blueprints/#when-something-is-wrong"
    },
    "learn/shop-logic/interruptions/": {
      "interrupt-a-task": "learn/shop-logic/interruptions/#interrupt-orders-yourself",
      "resume-restart-or-abandon": "learn/shop-logic/interruptions/#choose-what-happens-to-the-other-order"
    },
    "learn/shop-logic/stock/": {
      "take-and-restock": "learn/shop-logic/stock/#take-a-box-for-each-order",
      "watch-the-level": "learn/shop-logic/stock/#watch-the-shelf-run-out",
      "hold-stock": "learn/shop-logic/stock/#put-boxes-on-a-shelf"
    },
    "learn/studies/trusting-results/": {
      "plot-the-start": "learn/studies/trusting-results/#leave-out-the-start",
      "compare-warm-ups": "learn/studies/trusting-results/#leave-out-the-start"
    },
    "learn/shop-logic/patience/": {
      "refuse-to-join": "learn/shop-logic/patience/#turn-orders-away",
      "leave-after-a-wait": "learn/shop-logic/patience/#give-up-after-a-wait",
      "count-who-left": "learn/shop-logic/patience/#compare-with-and-without-patience"
    },
    "learn/shop-logic/flow-of-tasks/": {
      "networks-and-bottlenecks": "how-to/analysis/check-against-theory/#read-a-network-of-tasks",
      "out-of-stock": "learn/shop-logic/flow-of-tasks/#choose-at-random",
      "carry-attributes": "learn/shop-logic/flow-of-tasks/#let-an-order-carry-values",
      "rework": "learn/shop-logic/flow-of-tasks/#count-the-extra-work",
      "chain-the-tasks": "learn/shop-logic/flow-of-tasks/#send-an-order-to-the-next-task"
    },
    "learn/inputs/choosing-inputs/": {
      "measured-times": "learn/inputs/choosing-inputs/#use-measured-times",
      "an-experts-range": "learn/inputs/choosing-inputs/#ask-someone-who-knows",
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
      "services-for-the-examples": "get-started/local-services/#start-what-an-example-needs",
      "starting-a-profile": "get-started/local-services/#start-what-an-example-needs",
      "endpoints-these-profiles-publish": "get-started/local-services/#connect-to-a-service"
    },
    "ai/": {
      "install-the-skill": "ai/plugin/#install-the-plugin",
      "check-the-install": "ai/plugin/#check-the-install",
      "tasks": "ai/agent-skill/#tasks",
      "sources": "ai/agent-skill/#sources"
    },
    "reference/yaml-keys/": {
      "running-a-blueprint": "reference/blueprint-rules/#previews",
      "include-a-file": "user-guide/writing-a-model/blueprints/#split-a-long-file",
      "security": "user-guide/writing-a-model/blueprints/#add-python-where-you-need-it",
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
      "busy-hour-figures": "learn/concepts/output-analysis/#busy-hour-figures",
      "test-the-model": "learn/first-model/first-simulation/#keep-the-answer-as-a-test",
      "what-you-get-and-why": "learn/first-model/first-simulation/#how-long-an-order-waits",
      "what-you-add": "learn/first-model/first-simulation/#describe-the-shop"
    },
    "learn/first-model/queues-and-capacity/": {
      "explain-the-load": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run",
      "networks-and-bottlenecks": "how-to/analysis/check-against-theory/#read-a-network-of-tasks",
      "tuning": "cli/explain/#desflow-explain",
      "run-it-with-more-packers": "learn/first-model/queues-and-capacity/#three-packers-are-enough",
      "waits-near-full-use": "learn/first-model/queues-and-capacity/#work-out-the-load",
      "find-the-bottleneck": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run"
    },
    "user-guide/resources/": {
      "how-it-works": "user-guide/resources/#find-your-page",
      "how-to-use-it": "user-guide/resources/#find-your-page",
      "pages-in-this-section": "user-guide/resources/#find-your-page",
      "task-priority": "user-guide/resources/priority-and-preemption/#task-priority",
      "preemption": "user-guide/resources/priority-and-preemption/#preemption",
      "several-resources": "user-guide/resources/several-resources/#take-two-at-once-or-hand-one-on",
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
      "how-it-works": "user-guide/tasks-and-processes/#one-task-in-eight-steps",
      "how-to-use-it": "user-guide/tasks-and-processes/#find-your-page",
      "pages-in-this-section": "user-guide/tasks-and-processes/#find-your-page",
      "a-process": "user-guide/tasks-and-processes/processes/#a-process",
      "processes-and-the-low-level-api": "user-guide/tasks-and-processes/processes/#what-a-process-can-do",
      "wait-signals-and-child-flows": "user-guide/tasks-and-processes/signals-and-waiting/#what-can-a-task-wait-for",
      "one-shot-signals": "user-guide/tasks-and-processes/signals-and-waiting/#signals-that-happen-once-and-signals-that-repeat",
      "start-a-flow-without-waiting": "user-guide/tasks-and-processes/signals-and-waiting/#start-work-and-do-not-wait",
      "be-told-when-a-flow-ends": "user-guide/tasks-and-processes/actions-on-events/#be-told-when-a-flow-ends",
      "actions-when-an-event-happens": "user-guide/tasks-and-processes/actions-on-events/#do-something-when-a-task-ends",
      "failures": "user-guide/tasks-and-processes/failures/#let-a-task-fail",
      "example-process-interaction": "user-guide/tasks-and-processes/processes/#example-process-interaction",
      "example-process-events": "user-guide/tasks-and-processes/signals-and-waiting/#example-process-events"
    },
    "user-guide/time-and-pacing/": {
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
      "search-for-the-best-setting": "user-guide/results/search-and-calibrate/#search-for-the-best-setting",
      "fit-a-model-to-observed-values": "user-guide/results/search-and-calibrate/#fit-a-model-to-observed-values",
      "pairing-and-random-streams": "user-guide/results/experiments/#same-customers-for-everyone",
      "how-it-works": "user-guide/results/experiments/#same-customers-for-everyone",
      "stability-and-limits": "user-guide/results/experiments/#all-settings",
      "reading-the-results": "user-guide/results/experiments/#run-it",
      "compare-designs": "user-guide/results/experiment-results/#compare-designs",
      "check-results": "user-guide/results/experiment-results/#check-results",
      "compare-with-observed-values": "user-guide/results/experiment-results/#compare-with-observed-values",
      "files": "user-guide/results/experiment-results/#files",
      "read-the-report": "user-guide/results/experiment-results/#read-the-report"
    },
    "user-guide/model-parts/task-flow/": {
      "record-key-and-fields": "user-guide/model-parts/values-and-records/#give-a-record-its-own-key",
      "values-a-task-draws": "user-guide/model-parts/values-and-records/#draw-a-value-once-and-use-it-again",
      "read-earlier-records": "user-guide/model-parts/values-and-records/#use-a-value-from-an-earlier-record",
      "carry-values-and-switch-arrivals": "user-guide/model-parts/values-and-records/#hand-a-value-to-later-tasks",
      "choose-the-next-task": "user-guide/model-parts/task-flow/#choose-by-a-rule",
      "weights": "user-guide/model-parts/task-flow/#choose-at-random",
      "attributes": "user-guide/model-parts/task-flow/#properties-of-an-order",
      "upstream": "user-guide/model-parts/task-flow/#read-what-the-task-before-did",
      "how-it-works": "reference/expressions/#names",
      "stability-and-limits": "user-guide/model-parts/task-flow/#good-to-know",
      "entity-key": "user-guide/model-parts/values-and-records/#give-a-record-its-own-key"
    },
    "user-guide/model-parts/arrivals-and-services/": {
      "start-entities": "user-guide/model-parts/start-entities/#choose-what-you-need",
      "how-to-use-it": "user-guide/model-parts/arrivals-and-services/#which-distribution",
      "how-it-works": "user-guide/model-parts/arrivals-and-services/#each-distribution-has-its-own-random-numbers",
      "seeding": "user-guide/model-parts/arrivals-and-services/#repeat-a-run",
      "durations": "user-guide/model-parts/arrivals-and-services/#write-times-as-durations",
      "under-live-changes": "user-guide/model-parts/arrivals-and-services/#change-the-times-during-a-run",
      "stability-and-limits": "user-guide/model-parts/arrivals-and-services/#mistakes-desflow-finds",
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
      "count-who-is-still-there": "learn/first-model/end-conditions/#count-who-is-left"
    },
    "learn/first-model/measuring-a-run/": {
      "counts-and-averages-over-time": "learn/first-model/measuring-a-run/#why-the-average-is-exact",
      "wait-and-service": "learn/first-model/measuring-a-run/#check-that-the-numbers-agree"
    },
    "learn/running-live/live-changes/": {
      "measure-against-a-baseline": "learn/running-live/live-changes/#compare-with-an-hour-without-the-jam"
    },
    "learn/running-live/streaming-out/": {
      "know-when-the-files-are-complete": "learn/running-live/streaming-out/#wait-for-the-run-to-return"
    },
    "learn/shop-logic/competing-resources/": {
      "one-order-of-acquisition": "learn/shop-logic/competing-resources/#avoid-two-tasks-that-block-each-other",
      "hold-one-while-waiting-for-another": "learn/shop-logic/competing-resources/#keep-the-picker"
    },
    "learn/shop-logic/filtered-inventory/": {
      "take-the-right-item": "learn/shop-logic/filtered-inventory/#take-a-shirt-of-the-right-size",
      "one-shelf-of-items": "learn/shop-logic/filtered-inventory/#put-shirts-on-the-shelf"
    },
    "learn/shop-logic/priorities/": {
      "order-the-queue": "learn/shop-logic/priorities/#let-express-orders-go-first",
      "give-express-orders-priority": "learn/shop-logic/priorities/#let-express-orders-go-first",
      "starvation": "learn/shop-logic/priorities/#know-what-it-costs-in-a-busy-shop"
    },
    "learn/shop-logic/process-interaction/": {
      "a-signal": "learn/shop-logic/process-interaction/#let-the-courier-send-a-signal",
      "wait-for-the-first-of-two": "learn/shop-logic/process-interaction/#wait-for-the-courier-or-the-limit"
    },
    "learn/studies/checking-a-model/": {
      "littles-law": "learn/studies/checking-a-model/#check-it-against-theory",
      "queueing-formulas-with-explain": "learn/studies/checking-a-model/#check-it-against-theory",
      "test-the-sensitivity": "learn/studies/checking-a-model/#compare-with-the-real-shop",
      "run-the-checks": "learn/studies/checking-a-model/#keep-the-checks"
    },
    "learn/studies/comparing-designs/": {
      "read-the-report": "learn/studies/comparing-designs/#check-the-answer"
    },
    "learn/studies/complete-model/": {
      "against-the-shop": "learn/studies/complete-model/#check-the-model",
      "against-theory": "learn/studies/complete-model/#check-the-model"
    },
    "learn/studies/parameter-sweeps/": {
      "sweep-one-input": "learn/studies/parameter-sweeps/#try-several-rates"
    },
    "learn/what-is-des/": {
      "from-model-to-records": "learn/what-is-des/#each-run-leaves-records",
      "terminating-or-steady-state": "learn/what-is-des/#some-questions-have-a-natural-end",
      "events-and-the-event-list": "learn/what-is-des/#time-jumps-from-event-to-event",
      "entities-resources-and-queues": "learn/what-is-des/#orders-wait-for-what-they-need"
    },
    "how-to/analysis/check-against-theory/": {
      "read-a-difference": "how-to/analysis/check-against-theory/#check-the-result"
    },
    "how-to/tools/performance-tuning/": {
      "measurements": "how-to/tools/performance-tuning/#steps"
    },
    "how-to/tools/yaml-advanced/": {
      "when-to-use-it": "how-to/tools/yaml-advanced/#look-for-a-key-first",
      "how-a-reference-is-resolved": "how-to/tools/yaml-advanced/#steps"
    },
    "server/settings/": {
      "settings": "server/settings/#server-variables",
      "who-can-upload-can-run-code": "server/team-access-and-workers/#let-your-team-in",
      "one-login-no-roles": "server/team-access-and-workers/#one-login-for-everybody",
      "serve-other-machines": "server/team-access-and-workers/#let-your-team-in",
      "add-single-sign-on": "server/team-access-and-workers/#https-and-single-sign-on",
      "let-a-web-site-use-the-rest-api": "server/api/#send-a-request",
      "serve-without-a-login": "server/settings/#server-variables",
      "get-a-notice-when-a-run-fails": "server/backup-upgrade-monitoring/#get-a-notice-when-a-run-fails",
      "read-the-servers-log": "server/backup-upgrade-monitoring/#read-the-servers-log",
      "check-that-the-server-works": "server/backup-upgrade-monitoring/#check-that-the-server-works"
    },
    "server/team-access-and-workers/": {
      "choose-a-setup": "server/#choose-a-setup",
      "keep-the-state-in-sqlite": "server/backup-upgrade-monitoring/#sqlite",
      "start-all-of-it-with-docker-compose": "server/docker/#start-with-docker-compose",
      "move-to-a-new-version": "server/backup-upgrade-monitoring/#move-to-a-new-version"
    },
    "server/backup-upgrade-monitoring/": {
      "metrics": "reference/records-and-telemetry/#server-metrics",
      "traces-of-the-entities": "server/backup-upgrade-monitoring/#get-an-alert-when-a-run-fails"
    },
    "server/docker/": {
      "start-the-server": "server/docker/#start-one-container",
      "move-to-a-new-version": "server/backup-upgrade-monitoring/#move-to-a-new-version"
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
