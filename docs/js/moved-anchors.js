// Sends a visitor who opens an old section link to the page the section moved to.
// The redirects plugin works per page and cannot see a hash, so a link such as
// user-guide/resources/#breakdowns would stay on the page that no longer holds it.
// The script acts only when the hash names no element on the page.
(function () {
  var MOVED = {
  "how-to/modelling/wait-for-one-or-all/": {
    "park-a-task-until-another-resumes-it": "user-guide/tasks-and-processes/advanced-waiting/#park-a-task-until-another-resumes-it",
    "wait-for-a-computed-number-of-branches": "user-guide/tasks-and-processes/advanced-waiting/#wait-for-a-computed-number-of-branches"
  },
  "user-guide/how-desflow-works/": {
    "what-it-is": "user-guide/how-desflow-works/#what-desflow-adds-to-simpy",
    "how-it-works": "user-guide/how-desflow-works/#one-run-from-start-to-end",
    "what-the-environment-holds": "user-guide/how-desflow-works/#one-run-from-start-to-end",
    "threads": "user-guide/how-desflow-works/#threads-and-queues",
    "simpy-and-desflow": "user-guide/how-desflow-works/#what-desflow-adds-to-simpy",
    "for-contributors": "user-guide/how-desflow-works/#read-the-code",
    "processes-the-environment-starts": "user-guide/how-desflow-works/#processes-that-desflow-starts"
  },
  "user-guide/writing-a-model/best-practices/": {
    "choose-the-form": "user-guide/writing-a-model/#which-to-choose",
    "how-it-works": "user-guide/writing-a-model/best-practices/#check-the-file-before-a-run",
    "use-a-generator-before-an-expression": "user-guide/writing-a-model/best-practices/#use-a-generator-with-a-good-name",
    "what-it-is": "user-guide/writing-a-model/best-practices/#write-one-formula-for-each-var",
    "how-to-use-it": "user-guide/writing-a-model/best-practices/#write-one-formula-for-each-var"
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
  "user-guide/live-runs-and-connectors/delivery-faults/": {
    "how-it-works": "user-guide/live-runs-and-connectors/delivery-faults/#good-to-know",
    "stability-and-limits": "user-guide/live-runs-and-connectors/delivery-faults/#good-to-know"
  },
  "user-guide/live-runs-and-connectors/egress/": {
    "kafka": "user-guide/live-runs-and-connectors/message-sinks/#kafka",
    "redis": "user-guide/live-runs-and-connectors/message-sinks/#redis",
    "http": "user-guide/live-runs-and-connectors/message-sinks/#http",
    "opentelemetry": "user-guide/live-runs-and-connectors/message-sinks/#opentelemetry",
    "parquet-and-json-lines": "user-guide/live-runs-and-connectors/table-sinks/#parquet-and-json-lines",
    "iceberg": "user-guide/live-runs-and-connectors/table-sinks/#iceberg",
    "postgresql": "user-guide/live-runs-and-connectors/table-sinks/#postgresql",
    "in-memory": "user-guide/live-runs-and-connectors/table-sinks/#in-memory",
    "how-it-works": "user-guide/live-runs-and-connectors/egress/#when-a-sink-is-slow",
    "stability-and-limits": "user-guide/live-runs-and-connectors/egress/#when-a-sink-is-slow"
  },
  "user-guide/live-runs-and-connectors/ingress/": {
    "how-it-works": "user-guide/live-runs-and-connectors/ingress/#when-a-change-lands",
    "stability-and-limits": "user-guide/live-runs-and-connectors/ingress/#when-a-message-is-wrong"
  },
  "user-guide/live-runs-and-connectors/": {
    "how-it-works": "user-guide/live-runs-and-connectors/#one-run-three-workers",
    "what-it-is": "user-guide/live-runs-and-connectors/#four-things-you-can-do",
    "how-to-use-it": "user-guide/live-runs-and-connectors/#four-things-you-can-do"
  },
  "user-guide/live-runs-and-connectors/live-parameters/": {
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
    "how-it-works": "user-guide/tasks-and-processes/tasks/#what-run-does"
  },
  "user-guide/model-parts/stores-and-containers/": {
    "declare-them": "user-guide/model-parts/stores-and-containers/#declare-them",
    "rank-the-waiting-gets-and-puts": "user-guide/model-parts/advanced-stores/#who-is-served-first",
    "custom-store-and-container-types": "user-guide/model-parts/advanced-stores/#write-your-own-type",
    "registry-paths-readings-and-conditions": "user-guide/model-parts/advanced-stores/#ask-what-is-inside",
    "how-it-works": "user-guide/model-parts/stores-and-containers/#how-it-is-served",
    "under-live-changes": "user-guide/model-parts/stores-and-containers/#change-the-stock-during-a-run",
    "stability-and-limits": "user-guide/model-parts/stores-and-containers/#how-it-is-served",
    "example-fuel-dock": "user-guide/model-parts/advanced-stores/#example-fuel-dock"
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
    "how-it-works": "user-guide/resources/priority-and-preemption/#preemption"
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
    "example-open-orders": "user-guide/resources/named-units/#example-open-orders"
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
    "what-apptask-does": "user-guide/tasks-and-processes/tasks/#what-a-task-does-step-by-step",
    "stability-and-limits": "user-guide/tasks-and-processes/tasks/#what-a-task-does-step-by-step"
  },
  "user-guide/model-parts/arrivals-from-data/": {
    "how-it-works": "user-guide/model-parts/arrivals-from-data/#rules-for-rare-cases",
    "stability-and-limits": "user-guide/model-parts/arrivals-from-data/#rules-for-rare-cases"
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
    "take-and-restock": "learn/shop-logic/stock/#take-a-box-for-each-order"
  },
  "learn/studies/trusting-results/": {
    "plot-the-start": "learn/studies/trusting-results/#leave-out-the-start",
    "compare-warm-ups": "learn/studies/trusting-results/#leave-out-the-start"
  },
  "learn/shop-logic/patience/": {
    "refuse-to-join": "learn/shop-logic/patience/#turn-orders-away",
    "leave-after-a-wait": "learn/shop-logic/patience/#give-up-after-a-wait"
  },
  "learn/shop-logic/flow-of-tasks/": {
    "networks-and-bottlenecks": "how-to/analysis/check-against-theory/#read-a-network-of-tasks"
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
  "learn/concepts/queueing-basics/": {
    "pollaczek-khinchine-formula": "learn/concepts/queueing-basics/#variation-lengthens-waits"
  },
  "learn/concepts/common-mistakes/": {
    "busy-hour-figures": "learn/concepts/output-analysis/#busy-hour-figures"
  },
  "learn/first-model/first-simulation/": {
    "busy-hour-figures": "learn/concepts/output-analysis/#busy-hour-figures"
  },
  "learn/first-model/queues-and-capacity/": {
    "explain-the-load": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run",
    "networks-and-bottlenecks": "how-to/analysis/check-against-theory/#read-a-network-of-tasks",
    "tuning": "cli/#check-it-before-a-long-run"
  },
  "user-guide/resources/": {
    "how-it-works": "user-guide/resources/#find-your-page",
    "how-to-use-it": "user-guide/resources/#find-your-page",
    "pages-in-this-section": "user-guide/resources/#find-your-page",
    "task-priority": "user-guide/resources/priority-and-preemption/#task-priority",
    "preemption": "user-guide/resources/priority-and-preemption/#preemption",
    "several-resources": "user-guide/resources/several-resources/#take-two-at-once-or-hand-one-on",
    "breakdowns": "user-guide/resources/priority-and-preemption/#breakdowns",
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
    "desflow.core.context.SimulationContext": "reference/api/#desflow.SimulationContext",
    "desflow.core.signals.Signal": "reference/api/#desflow.Signal",
    "desflow.core.signals.SignalFailed": "reference/api/#desflow.SignalFailed",
    "desflow.core.task.TaskFailed": "reference/api/#desflow.TaskFailed",
    "desflow.core.task.NO_RECORD": "reference/api/#desflow.NO_RECORD",
    "desflow.models.flow.Entity": "reference/api/#desflow.Entity",
    "desflow.models.flow.Upstream": "reference/api/#desflow.Upstream",
    "desflow.core.flow.Router": "reference/api/#desflow.Router",
    "desflow.core.flow.Transfer": "reference/api/#desflow.Transfer",
    "desflow.loading.load_context": "reference/api/#desflow.load_context",
    "desflow.blueprint.build.Preview": "reference/api/#desflow.blueprint.Preview",
    "desflow.blueprint.loader.BlueprintError": "reference/api/#desflow.blueprint.BlueprintError",
    "desflow.analysis.runner.replicate": "reference/api/#desflow.replicate",
    "desflow.analysis.runner.Replications": "reference/api/#desflow.Replications",
    "desflow.analysis.models.LowLevelModel": "reference/api/#desflow.LowLevelModel",
    "desflow.analysis.intervals.interval": "reference/api/#desflow.analysis.interval",
    "desflow.analysis.intervals.Interval": "reference/api/#desflow.analysis.Interval",
    "desflow.analysis.intervals.t_quantile": "reference/api/#desflow.analysis.t_quantile",
    "desflow.analysis.runner.run_experiment": "reference/api/#desflow.run_experiment",
    "desflow.analysis.spec.ExperimentSpec": "reference/api/#desflow.ExperimentSpec",
    "desflow.analysis.spec.load_experiment": "reference/api/#desflow.analysis.load_experiment",
    "desflow.analysis.results.ExperimentResult": "reference/api/#desflow.ExperimentResult",
    "desflow.analysis.results.CheckFailed": "reference/api/#desflow.CheckFailed",
    "desflow.analysis.fit.fit_column": "reference/api/#desflow.fit_column",
    "desflow.analysis.fit.FitResult": "reference/api/#desflow.FitResult",
    "desflow.analysis.fit.Candidate": "reference/api/#desflow.analysis.Candidate",
    "desflow.explain.models.Explanation": "reference/api/#desflow.explain.Explanation",
    "desflow.explain.graph.build_graph": "reference/api/#desflow.explain.build_graph",
    "desflow.explain.analysis.analyze": "reference/api/#desflow.explain.analyze",
    "desflow.explain.render.render_terminal": "reference/api/#desflow.explain.render_terminal",
    "desflow.explain.render.to_json": "reference/api/#desflow.explain.to_json",
    "desflow.core.environment.DynamicRealtimeEnvironment": "reference/api/#desflow.DynamicRealtimeEnvironment",
    "desflow.core.registry.SimulationRegistry": "reference/api/#desflow.SimulationRegistry",
    "desflow.core.registry.ParamChange": "reference/api/#desflow.ParamChange",
    "desflow.core.registry.ParamRejected": "reference/api/#desflow.ParamRejected",
    "desflow.models.params.SimParameter": "reference/api/#desflow.SimParameter",
    "desflow.models.params.CapacityConfig": "reference/api/#desflow.CapacityConfig",
    "desflow.models.params.DistributionConfig": "reference/api/#desflow.DistributionConfig",
    "desflow.models.params.ContainerConfig": "reference/api/#desflow.ContainerConfig",
    "desflow.models.params.BreakdownConfig": "reference/api/#desflow.BreakdownConfig",
    "desflow.models.schemas.TelemetryPayload": "reference/api/#desflow.TelemetryPayload",
    "desflow.models.schemas.EventPayload": "reference/api/#desflow.EventPayload",
    "desflow.models.schemas.LabelPayload": "reference/api/#desflow.LabelPayload",
    "desflow.models.schemas.BaseStreamPayload": "reference/api/#desflow.models.BaseStreamPayload",
    "desflow.core.sampler.Sampler": "reference/api/#desflow.Sampler",
    "desflow.utils.time_to_seconds": "reference/api/#desflow.time_to_seconds",
    "desflow.resources.resource.ResourceBase": "reference/api/#desflow.ResourceBase",
    "desflow.resources.resource.DynamicResource": "reference/api/#desflow.DynamicResource",
    "desflow.resources.container.ContainerBase": "reference/api/#desflow.ContainerBase",
    "desflow.resources.container.DynamicContainer": "reference/api/#desflow.DynamicContainer",
    "desflow.resources.store.StoreBase": "reference/api/#desflow.StoreBase",
    "desflow.resources.store.DynamicStore": "reference/api/#desflow.DynamicStore",
    "desflow.core.breakdowns.run_breakdowns": "reference/api/#desflow.run_breakdowns",
    "desflow.core.scenario.run_scenario": "reference/api/#desflow.run_scenario",
    "desflow.core.replay.read_trace": "reference/api/#desflow.read_trace"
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
