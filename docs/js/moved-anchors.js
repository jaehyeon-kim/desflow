// Sends a visitor who opens an old section link to the page the section moved to.
// The redirects plugin works per page and cannot see a hash, so a link such as
// user-guide/resources/#breakdowns would stay on the page that no longer holds it.
// The script acts only when the hash names no element on the page.
(function () {
  var MOVED = {
    "build-a-model/build-from-your-data/": {
      "one-shop-three-ways": "build-a-model/build-from-your-data/#comparison-of-the-commands"
    },
    "server/": {
      "set-up-the-server": "server/#setup-and-operation"
    },
    "build-a-model/resources-and-queues/leave-or-skip-a-queue/": {
      "settle-a-tie-between-a-grant-and-a-patience": "build-a-model/resources-and-queues/leave-or-skip-a-queue/#leave-after-a-wait-and-refuse-to-join"
    },
    "generate-and-send-data/write-records-out/redis-and-postgresql/": {
      "avro-protobuf-and-passwords": "generate-and-send-data/kafka/write-to-kafka/#avro-protobuf-and-passwords",
      "choose-the-topic-of-a-record": "generate-and-send-data/kafka/write-to-kafka/#choose-the-topic-of-a-record",
      "create-and-empty-topics": "generate-and-send-data/kafka/write-to-kafka/#create-and-empty-topics",
      "kafka": "generate-and-send-data/kafka/write-to-kafka/#configure-the-sink",
      "a-process-of-its-own": "generate-and-send-data/kafka/write-to-kafka/#configure-the-sink"
    },
    "generate-and-send-data/fields-and-values/values-and-records/": {
      "rules-for-rare-cases": "generate-and-send-data/fields-and-values/values-and-records/#rules-and-limits",
      "record-format": "generate-and-send-data/fields-and-values/values-and-records/#records-of-the-example",
      "give-a-record-its-own-key": "generate-and-send-data/fields-and-values/values-and-records/#record-keys",
      "hand-a-value-to-later-tasks": "generate-and-send-data/fields-and-values/values-and-records/#pass-a-value-to-later-tasks",
      "what-the-records-look-like": "generate-and-send-data/fields-and-values/values-and-records/#records-of-the-example"
    },
    "build-a-model/when-things-happen/start-entities/": {
      "rules-for-rare-cases": "build-a-model/when-things-happen/start-entities/#rules-and-limits",
      "choose-what-you-need": "build-a-model/when-things-happen/start-entities/#ways-to-start-entities"
    },
    "build-a-model/build-from-your-data/log-sources-and-formats/": {
      "orders-with-items-vans-with-orders": "build-a-model/build-from-your-data/log-sources-and-formats/#object-centric-logs"
    },
    "reference/performance/speed-figures/": {
      "speed-with-each-sink": "reference/performance/speed-figures/#kafka",
      "reasons-for-the-differences": "reference/performance/speed-figures/#why-some-rows-are-slower",
      "several-sinks": "reference/performance/speed-figures/#other-sinks",
      "limits-of-one-run": "generate-and-send-data/size-and-speed/tune-performance/#limits-of-one-run"
    },
    "reference/simpy/coming-from-simpy/": {
      "performance": "reference/performance/speed-figures/#kafka",
      "what-desflow-changes": "reference/simpy/coming-from-simpy/#differences-from-simpy",
      "what-it-costs": "reference/performance/speed-figures/#kafka"
    },
    "generate-and-send-data/write-records-out/record-format/": {
      "what-each-sink-writes": "generate-and-send-data/write-records-out/choose-a-sink/#format-of-each-sink",
      "format-by-sink": "generate-and-send-data/write-records-out/choose-a-sink/#format-of-each-sink",
      "task-events": "generate-and-send-data/write-records-out/record-format/#events-of-a-task",
      "compatibility": "generate-and-send-data/write-records-out/record-format/#record-shape",
      "what-stays-the-same": "generate-and-send-data/write-records-out/record-format/#record-shape"
    },
    "reference/simpy/simpy-compatibility/": {
      "environment-and-the-event-list": "reference/simpy/simpy-compatibility/#environment",
      "events-and-callbacks": "reference/simpy/simpy-compatibility/#events-and-timeout",
      "processes-and-waiting-for-a-process": "reference/simpy/simpy-compatibility/#processes",
      "waiting-for-one-or-all": "reference/simpy/simpy-compatibility/#conditions",
      "containers-and-stores": "reference/simpy/simpy-compatibility/#containers",
      "real-time-environment": "reference/simpy/simpy-compatibility/#real-time"
    },
    "reference/python-rules/": {
      "what-the-builder-refuses": "reference/python-rules/#refused-arguments"
    },
    "build-a-model/ways-to-write-it/expressions/": {
      "what-is-refused": "build-a-model/ways-to-write-it/expressions/#refused-expressions"
    },
    "integrations/dagster/": {
      "materialize-it-once": "integrations/dagster/#materialize-the-asset"
    },
    "integrations/prefect/": {
      "run-it-every-night": "integrations/prefect/#schedule-the-flow"
    },
    "integrations/": {
      "one-shop-for-every-orchestrator": "integrations/#example-model",
      "figures-each-page-reads": "integrations/#study-with-a-check",
      "a-study-that-can-fail": "integrations/#study-with-a-check"
    },
    "build-a-model/ways-to-write-it/set-up-your-editor/": {
      "what-the-editor-cannot-check": "build-a-model/ways-to-write-it/set-up-your-editor/#limits-of-the-editor"
    },
    "generate-and-send-data/write-records-out/custom-connectors/": {
      "use-them": "generate-and-send-data/write-records-out/custom-connectors/#use-the-connectors"
    },
    "build-a-model/when-things-happen/opening-hours-and-rush-times/": {
      "return-each-parameter-to-its-usual-value": "build-a-model/when-things-happen/opening-hours-and-rush-times/#change-demand-and-staff-for-a-rush",
      "write-one-step-for-each-change": "build-a-model/when-things-happen/opening-hours-and-rush-times/#change-demand-and-staff-for-a-rush",
      "find-the-path-of-each-parameter": "build-a-model/when-things-happen/opening-hours-and-rush-times/#change-demand-and-staff-for-a-rush",
      "boundaries": "build-a-model/when-things-happen/scenarios-and-incidents/#write-a-scenario",
      "know-what-a-step-reaches": "build-a-model/when-things-happen/opening-hours-and-rush-times/#effect-of-a-step",
      "give-the-shop-opening-hours": "build-a-model/when-things-happen/opening-hours-and-rush-times/#set-the-opening-hours"
    },
    "build-a-model/tasks-and-routes/serve-in-batches/": {
      "know-what-happens-to-a-member": "build-a-model/tasks-and-routes/serve-in-batches/#state-of-a-batch-member"
    },
    "build-a-model/build-from-your-data/fit-a-distribution/": {
      "make-the-columns": "build-a-model/build-from-your-data/fit-a-distribution/#before-you-start",
      "fit-the-packing-times": "build-a-model/build-from-your-data/fit-a-distribution/#write-a-model-of-the-step",
      "fit-the-gaps-between-orders": "build-a-model/build-from-your-data/fit-a-distribution/#check-the-arrivals-and-the-people",
      "put-the-fits-into-the-model": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-fit-in-another-model",
      "no-good-fit": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-measured-times",
      "quality-of-the-fit": "build-a-model/build-from-your-data/fit-a-distribution/#judge-the-quality-of-the-fit",
      "read-the-table": "build-a-model/build-from-your-data/fit-a-distribution/#read-the-table-of-distributions",
      "make-the-column": "build-a-model/build-from-your-data/fit-a-distribution/#before-you-start",
      "fit-the-column": "build-a-model/build-from-your-data/fit-a-distribution/#write-a-model-of-the-step",
      "load-the-fit": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-fit-in-another-model",
      "fit-it": "build-a-model/build-from-your-data/fit-a-distribution/#write-a-model-of-the-step",
      "load-it": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-fit-in-another-model",
      "when-nothing-fits": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-measured-times",
      "can-you-trust-it": "build-a-model/build-from-your-data/fit-a-distribution/#judge-the-quality-of-the-fit",
      "how-the-best-one-is-found": "cli/fit/#selection-method",
      "how-it-works": "cli/fit/#selection-method",
      "how-the-best-is-chosen": "cli/fit/#selection-method",
      "selection-method": "cli/fit/#selection-method",
      "aic-and-the-ks-test": "cli/fit/#aic-and-the-ks-test",
      "read-the-result": "cli/fit/#results-in-python",
      "results-in-python": "cli/fit/#results-in-python",
      "outcomes": "build-a-model/build-from-your-data/fit-a-distribution/#read-the-table-of-distributions",
      "when-a-distribution-is-not-used": "build-a-model/build-from-your-data/fit-a-distribution/#read-the-table-of-distributions",
      "options": "cli/fit/#options",
      "load-the-settings": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-fit-in-another-model",
      "load-the-result": "build-a-model/build-from-your-data/fit-a-distribution/#use-the-fit-in-another-model",
      "stability-and-limits": "build-a-model/build-from-your-data/fit-a-distribution/#judge-the-quality-of-the-fit"
    },
    "run-a-study/compare-designs/number-of-workers/": {
      "work-it-out-on-paper": "run-a-study/compare-designs/number-of-workers/#calculate-the-load",
      "try-two-three-and-four": "run-a-study/compare-designs/number-of-workers/#compare-two-three-and-four-workers",
      "read-the-answer": "run-a-study/compare-designs/number-of-workers/#read-the-report"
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
    "ai/draft-a-model/": {
      "ask": "ai/draft-a-model/#prompt",
      "check-the-reply": "ai/draft-a-model/#review-the-result"
    },
    "build-a-model/time-and-run-control/start-with-open-work/": {
      "ask-more-than-once": "build-a-model/time-and-run-control/start-with-open-work/#several-start-states",
      "what-is-not-possible": "build-a-model/time-and-run-control/start-with-open-work/#limits"
    },
    "build-a-model/time-and-run-control/drive-a-run-from-python/": {
      "trace-every-event": "build-a-model/time-and-run-control/drive-a-run-from-python/#print-each-step",
      "what-run-does": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run",
      "look-and-change-while-it-stands-still": "build-a-model/time-and-run-control/drive-a-run-from-python/#read-and-change-between-segments",
      "inside-a-service": "build-a-model/time-and-run-control/drive-a-run-from-python/#run-inside-a-web-service",
      "see-every-step-in-the-records": "build-a-model/time-and-run-control/drive-a-run-from-python/#print-each-step"
    },
    "build-a-model/waiting-and-signals/actions-on-events/": {
      "do-something-when-a-task-ends": "build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task",
      "do-something-when-a-signal-fires": "build-a-model/waiting-and-signals/actions-on-events/#actions-of-a-signal",
      "stop-other-work": "build-a-model/waiting-and-signals/actions-on-events/#interrupt-tasks",
      "be-told-when-a-flow-ends": "build-a-model/waiting-and-signals/actions-on-events/#end-of-a-flow"
    },
    "run-a-study/measure-one-run/statistic-definitions/": {
      "which-orders-are-in-the-number": "run-a-study/measure-one-run/statistic-definitions/#tasks",
      "entities-in-a-statistic": "run-a-study/measure-one-run/statistic-definitions/#tasks",
      "averages-over-time": "run-a-study/measure-one-run/statistic-definitions/#resources-and-units",
      "waits-and-services": "run-a-study/measure-one-run/statistic-definitions/#tasks",
      "special-cases": "run-a-study/measure-one-run/statistic-definitions/#resources-and-units",
      "statistics-in-the-low-level-api": "run-a-study/measure-one-run/statistic-definitions/#calls-of-the-low-level-api",
      "minimal": "run-a-study/measure-one-run/statistic-definitions/#resources-and-units",
      "basic": "run-a-study/measure-one-run/statistic-definitions/#resources-and-units",
      "typical": "run-a-study/measure-one-run/statistic-definitions/#tasks",
      "all": "run-a-study/measure-one-run/statistic-definitions/#tasks"
    },
    "run-a-study/compare-designs/search-and-calibrate/": {
      "how-sure-is-the-answer": "run-a-study/compare-designs/search-and-calibrate/#uncertainty-of-the-result"
    },
    "run-a-study/": {
      "find-your-page": "run-a-study/#pages"
    },
    "build-a-model/when-things-happen/scenarios-and-incidents/": {
      "script-an-experiment": "build-a-model/when-things-happen/scenarios-and-incidents/#write-a-scenario",
      "close-an-arrival-and-open-it-again": "build-a-model/when-things-happen/scenarios-and-incidents/#stop-and-resume-an-arrival",
      "record-what-a-change-was-for": "build-a-model/when-things-happen/scenarios-and-incidents/#labels-of-a-change"
    },
    "run-live/use-an-outside-model/": {
      "ask-for-each-visitor": "run-live/use-an-outside-model/#request-a-decision-per-entity"
    },
    "test-your-systems/test-a-data-pipeline/": {
      "make-the-same-records-every-time": "test-your-systems/test-a-data-pipeline/#run-the-test-on-every-change",
      "generate-repeatable-records": "test-your-systems/test-a-data-pipeline/#run-the-test-on-every-change",
      "write-the-test": "test-your-systems/test-a-data-pipeline/#run-the-test-on-every-change",
      "add-the-workflow": "test-your-systems/test-a-data-pipeline/#run-the-test-on-every-change",
      "when-the-records-differ": "run-a-study/check-the-model/test-a-model/#differences-between-runs",
      "differences-between-runs": "run-a-study/check-the-model/test-a-model/#differences-between-runs",
      "test-records-without-kafka": "run-a-study/check-the-model/test-a-model/#test-all-records"
    },
    "test-your-systems/": {
      "find-your-test": "test-your-systems/#test-types",
      "two-kinds-of-fault": "test-your-systems/#fault-types"
    },
    "learn/inputs/local-replay/": {
      "what-to-do-about-it": "learn/inputs/local-replay/#model-the-arrivals"
    },
    "learn/inputs/changing-demand/": {
      "a-rush-lasts-longer-than-the-rush": "learn/inputs/changing-demand/#recovery-after-the-rush"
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
      "supported-versions-and-platforms": "get-started/installation/#supported-platforms",
      "what-is-not-covered": "about/compatibility/#parts-without-a-guarantee",
      "no-silent-change-to-results": "about/compatibility/#changes-to-results",
      "how-it-is-tested": "about/compatibility/#parts-without-a-guarantee"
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
      "from-a-file-to-an-answer": "run-a-study/#run-a-study",
      "typical-workflow": "run-a-study/#run-a-study",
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
      "how-it-works": "cli/explain/#calculation-method",
      "what-it-is": "cli/#commands",
      "how-to-use-it": "run-a-study/#run-a-study",
      "stability-and-limits": "cli/#exit-codes"
    },
    "build-a-model/waiting-and-signals/wait-for-one-or-all/": {
      "park-a-task-until-another-resumes-it": "build-a-model/waiting-and-signals/advanced-waiting/#park-a-task-until-another-resumes-it",
      "wait-for-a-computed-number-of-branches": "build-a-model/waiting-and-signals/advanced-waiting/#wait-for-a-computed-number-of-branches"
    },
    "build-a-model/best-practices/": {
      "choose-names-you-can-keep": "build-a-model/best-practices/#use-stable-names",
      "choose-the-form": "get-started/yaml-or-python/#which-to-choose",
      "how-it-works": "build-a-model/best-practices/#check-the-file-before-a-run",
      "use-a-generator-before-an-expression": "build-a-model/best-practices/#keep-formulas-short",
      "use-a-generator-with-a-good-name": "build-a-model/best-practices/#keep-formulas-short",
      "write-one-formula-for-each-var": "build-a-model/best-practices/#keep-formulas-short",
      "move-logic-to-python": "build-a-model/best-practices/#keep-formulas-short",
      "plan-what-changes-during-a-run": "build-a-model/best-practices/#put-numbers-that-change-under-variables",
      "test-the-model": "build-a-model/best-practices/#write-a-test",
      "what-it-is": "build-a-model/best-practices/#start-small",
      "how-to-use-it": "build-a-model/best-practices/#start-small"
    },
    "build-a-model/ways-to-write-it/low-level-api/": {
      "pack-one-order": "build-a-model/ways-to-write-it/low-level-api/#task-process",
      "let-orders-arrive": "build-a-model/ways-to-write-it/low-level-api/#arrival-process",
      "measure-something-yourself": "build-a-model/ways-to-write-it/low-level-api/#custom-statistics",
      "change-the-shop-from-inside": "build-a-model/ways-to-write-it/low-level-api/#change-parameters-from-a-process",
      "when-something-goes-wrong": "build-a-model/ways-to-write-it/low-level-api/#errors",
      "low-level-forms-of-the-keys": "reference/python-rules/#low-level-forms-of-the-keys",
      "read-a-value-an-expression-and-a-trace": "reference/python-rules/#read-a-value-an-expression-and-a-trace",
      "how-it-works": "build-a-model/ways-to-write-it/low-level-api/#six-steps",
      "stability-and-limits": "reference/python-rules/#low-level-checks",
      "what-it-is": "build-a-model/ways-to-write-it/low-level-api/#six-steps",
      "how-to-use-it": "build-a-model/ways-to-write-it/low-level-api/#set-up-the-shop",
      "start-the-processes-and-run": "build-a-model/ways-to-write-it/low-level-api/#start-and-run"
    },
    "build-a-model/ways-to-write-it/builder-api/": {
      "attach-the-connectors": "build-a-model/ways-to-write-it/builder-api/#attach-a-sink",
      "first-describe-then-run": "build-a-model/ways-to-write-it/builder-api/#structure-of-a-builder-program",
      "add-what-is-around-it": "build-a-model/ways-to-write-it/builder-api/#add-scenarios-and-connectors",
      "run-it": "build-a-model/ways-to-write-it/builder-api/#run-the-model",
      "arguments-for-the-keys-of-a-blueprint": "reference/python-rules/#builder-arguments-by-call",
      "how-it-works": "build-a-model/ways-to-write-it/builder-api/#structure-of-a-builder-program",
      "stability-and-limits": "reference/python-rules/#refused-arguments",
      "what-it-is": "build-a-model/ways-to-write-it/builder-api/#structure-of-a-builder-program",
      "how-to-use-it": "build-a-model/ways-to-write-it/builder-api/#write-the-model"
    },
    "get-started/yaml-or-python/": {
      "why-you-can-change-your-mind": "get-started/yaml-or-python/#change-the-form-later",
      "read-next": "get-started/yaml-or-python/#related-pages",
      "what-it-is": "get-started/yaml-or-python/#change-the-form-later",
      "how-to-use-it": "get-started/yaml-or-python/#which-to-choose",
      "how-it-works": "get-started/yaml-or-python/#change-the-form-later"
    },
    "test-your-systems/test-an-ai-agent/": {
      "describe-what-can-go-wrong": "test-your-systems/test-an-ai-agent/#define-the-faults",
      "test-an-assistant": "test-your-systems/test-an-ai-agent/#connect-an-assistant",
      "test-your-own-agent": "test-your-systems/test-an-ai-agent/#score-an-agent-from-a-program",
      "plant-a-harder-fault": "test-your-systems/test-an-ai-agent/#example-two-label-printers",
      "what-the-agent-sees": "test-your-systems/test-an-ai-agent/#tools-of-the-agent",
      "read-the-score": "test-your-systems/test-an-ai-agent/#score",
      "keep-the-test-fair": "test-your-systems/test-an-ai-agent/#isolate-the-agent",
      "train-an-agent-with-openenv": "test-your-systems/openenv-environment/#start-the-environment"
    },
    "test-your-systems/all-delivery-faults/": {
      "what-can-go-wrong": "test-your-systems/all-delivery-faults/#fault-types",
      "give-a-sink-its-faults": "test-your-systems/all-delivery-faults/#configure-the-faults",
      "choose-which-records-can-be-faulted": "test-your-systems/all-delivery-faults/#select-records",
      "switch-a-fault-on-and-off": "test-your-systems/all-delivery-faults/#change-a-fault-rate-during-a-run",
      "check-a-pipeline-against-the-truth": "test-your-systems/all-delivery-faults/#compare-with-the-correct-records",
      "good-to-know": "test-your-systems/all-delivery-faults/#rules-and-limits",
      "how-it-works": "test-your-systems/all-delivery-faults/#rules-and-limits",
      "stability-and-limits": "test-your-systems/all-delivery-faults/#rules-and-limits"
    },
    "generate-and-send-data/write-records-out/choose-a-sink/": {
      "which-sink": "generate-and-send-data/write-records-out/choose-a-sink/#sink-types",
      "choose-what-each-sink-gets": "generate-and-send-data/write-records-out/choose-a-sink/#filter-records-by-sink",
      "write-the-value-alone": "generate-and-send-data/write-records-out/choose-a-sink/#omit-the-envelope",
      "when-a-sink-is-slow-or-breaks": "generate-and-send-data/write-records-out/choose-a-sink/#backpressure-and-failures",
      "what-is-lost-or-arrives-twice": "generate-and-send-data/write-records-out/choose-a-sink/#delivery-guarantees",
      "when-a-sink-is-slow": "generate-and-send-data/write-records-out/choose-a-sink/#backpressure-and-failures",
      "kafka": "generate-and-send-data/kafka/write-to-kafka/#configure-the-sink",
      "redis": "generate-and-send-data/write-records-out/redis-and-postgresql/#redis",
      "http": "generate-and-send-data/write-records-out/http-and-opentelemetry/#http",
      "opentelemetry": "generate-and-send-data/write-records-out/http-and-opentelemetry/#opentelemetry",
      "parquet-and-json-lines": "generate-and-send-data/write-records-out/files-s3-and-cloud-storage/#choose-the-store",
      "iceberg": "generate-and-send-data/write-records-out/write-to-iceberg-tables/#choose-the-catalog",
      "postgresql": "generate-and-send-data/write-records-out/redis-and-postgresql/#postgresql",
      "in-memory": "generate-and-send-data/write-records-out/keep-records-in-memory/#add-the-sink",
      "how-it-works": "generate-and-send-data/write-records-out/choose-a-sink/#backpressure-and-failures",
      "stability-and-limits": "generate-and-send-data/write-records-out/choose-a-sink/#backpressure-and-failures",
      "what-it-is": "generate-and-send-data/write-records-out/choose-a-sink/#sink-types",
      "egress-batching-and-delivery": "generate-and-send-data/write-records-out/choose-a-sink/#batch-size-and-flush-interval"
    },
    "run-live/receive-messages/": {
      "which-connector": "run-live/receive-messages/#connector-types",
      "when-a-change-lands": "run-live/receive-messages/#time-of-a-change",
      "when-a-message-is-wrong": "run-live/receive-messages/#invalid-messages",
      "how-it-works": "run-live/receive-messages/#time-of-a-change",
      "stability-and-limits": "run-live/receive-messages/#invalid-messages"
    },
    "run-live/": {
      "what-you-can-do": "run-live/#pages",
      "how-it-works": "run-live/#pages",
      "one-run-three-workers": "run-live/#pages",
      "threads": "run-live/#pages",
      "threads-and-queues": "run-live/#pages",
      "two-kinds-of-queue": "run-live/#pages",
      "processes-that-desflow-starts": "run-live/#pages",
      "processes-the-environment-starts": "run-live/#pages",
      "read-the-code": "run-live/#pages",
      "for-contributors": "run-live/#pages",
      "how-a-yaml-file-becomes-builder-calls": "get-started/yaml-or-python/#change-the-form-later",
      "what-desflow-adds-to-simpy": "reference/simpy/coming-from-simpy/#differences-from-simpy",
      "simpy-and-desflow": "reference/simpy/coming-from-simpy/#differences-from-simpy",
      "what-a-low-level-script-uses": "reference/simpy/coming-from-simpy/#differences-from-simpy",
      "one-run-from-start-to-end": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run",
      "what-run-does": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run",
      "what-the-environment-holds": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run",
      "how-a-builder-script-becomes-a-run": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run",
      "rules-of-the-simulation": "build-a-model/time-and-run-control/#rules-of-the-simulation",
      "what-it-is": "run-live/#pages",
      "how-to-use-it": "run-live/#pages"
    },
    "run-live/change-values-live/": {
      "order-of-processing": "run-live/change-values-live/#allowed-values",
      "what-happens-then": "run-live/change-values-live/#effect-of-a-change",
      "which-values-are-allowed": "run-live/change-values-live/#allowed-values",
      "know-whether-a-change-was-refused": "run-live/change-values-live/#refused-changes",
      "follow-every-change": "run-live/change-values-live/#change-records",
      "how-a-value-gets-in": "run-live/change-values-live/#allowed-values",
      "example-models-that-learn-outside": "run-live/use-an-outside-model/#write-the-model",
      "know-what-a-path-accepts": "run-live/change-values-live/#allowed-values",
      "script-an-experiment": "build-a-model/when-things-happen/scenarios-and-incidents/#write-a-scenario",
      "repeat-a-step-every-day": "build-a-model/when-things-happen/scenarios-and-incidents/#repeat-a-step-every-day",
      "random-incidents": "build-a-model/when-things-happen/scenarios-and-incidents/#random-incidents",
      "record-what-a-change-was-for": "build-a-model/when-things-happen/scenarios-and-incidents/#labels-of-a-change",
      "how-it-works": "run-live/change-values-live/#allowed-values",
      "under-live-changes": "run-live/change-values-live/#effect-of-a-change",
      "stability-and-limits": "run-live/change-values-live/#allowed-values"
    },
    "run-a-study/compare-designs/experiment-results/": {
      "how-it-works": "run-a-study/compare-designs/experiment-results/#compare-designs"
    },
    "run-a-study/repeat-the-run/number-of-runs-and-warm-up/": {
      "all-options": "run-a-study/repeat-the-run/number-of-runs-and-warm-up/#options",
      "what-the-sinks-receive": "run-a-study/repeat-the-run/number-of-runs-and-warm-up/#records-of-replications",
      "how-it-is-computed": "run-a-study/repeat-the-run/number-of-runs-and-warm-up/#calculation",
      "how-it-works": "run-a-study/repeat-the-run/number-of-runs-and-warm-up/#calculation",
      "read-the-result": "run-a-study/repeat-the-run/number-of-runs-and-warm-up/#read-the-result-in-python",
      "stability-and-limits": "run-a-study/repeat-the-run/number-of-runs-and-warm-up/#options"
    },
    "run-a-study/measure-one-run/built-in-statistics/": {
      "read-the-names": "run-a-study/measure-one-run/built-in-statistics/#names-of-the-statistics",
      "add-readings-of-your-own": "run-a-study/measure-one-run/built-in-statistics/#custom-readings",
      "how-it-works": "run-a-study/measure-one-run/statistic-definitions/#resources-and-units",
      "which-entities-a-count-covers": "run-a-study/measure-one-run/statistic-definitions/#tasks",
      "stability-and-limits": "run-a-study/measure-one-run/built-in-statistics/#choose-a-level"
    },
    "build-a-model/time-and-run-control/start-end-and-warm-up/": {
      "order-at-one-instant": "build-a-model/ways-to-write-it/low-level-api/#order-at-one-instant",
      "two-things-at-the-same-moment": "build-a-model/ways-to-write-it/low-level-api/#order-at-one-instant",
      "run-length": "build-a-model/time-and-run-control/start-end-and-warm-up/#end-after-a-time",
      "run-length_1": "build-a-model/time-and-run-control/start-end-and-warm-up/#end-after-a-time",
      "start-with-open-work": "build-a-model/time-and-run-control/start-with-open-work/#list-the-open-orders",
      "step-and-peek": "build-a-model/time-and-run-control/drive-a-run-from-python/#step-and-peek",
      "run-in-segments": "build-a-model/time-and-run-control/drive-a-run-from-python/#run-in-segments",
      "how-it-works": "build-a-model/ways-to-write-it/low-level-api/#order-at-one-instant"
    },
    "run-live/speed-and-pacing/": {
      "time-zone": "build-a-model/time-and-run-control/#time-zone",
      "logical-start-time": "build-a-model/time-and-run-control/#logical-start-time",
      "go-on-after-a-pause": "run-live/speed-and-pacing/#resume-after-a-pause",
      "how-it-works": "run-live/speed-and-pacing/#go-live"
    },
    "build-a-model/build-from-your-data/discover-a-model/": {
      "measure-a-model-you-wrote": "build-a-model/build-from-your-data/discover-a-model/#measure-an-existing-model",
      "three-commands": "build-a-model/build-from-your-data/#when-to-use-which",
      "tune-the-model": "build-a-model/build-from-your-data/discover-a-model/#tune-the-settings",
      "get-a-log": "build-a-model/build-from-your-data/discover-a-model/#log-format",
      "let-the-log-choose-the-settings": "build-a-model/build-from-your-data/discover-a-model/#tune-the-settings",
      "read-the-numbers": "build-a-model/build-from-your-data/discover-a-model/#read-the-report",
      "read-the-fields": "cli/discover/#fields",
      "change-the-capacity": "build-a-model/build-from-your-data/discover-a-model/#simulate-more-orders",
      "ask-a-question": "build-a-model/build-from-your-data/discover-a-model/#simulate-more-orders",
      "ask-about-a-shop-that-closes": "build-a-model/build-from-your-data/discover-a-model/#opening-hours",
      "model-opening-hours": "build-a-model/build-from-your-data/discover-a-model/#opening-hours",
      "what-the-log-must-look-like": "build-a-model/build-from-your-data/discover-a-model/#log-format",
      "let-desflow-improve-the-model": "build-a-model/build-from-your-data/discover-a-model/#tune-the-settings",
      "no-log-use-sample-records": "generate-and-send-data/fields-and-values/records-from-sample-or-schema/#start-from-sample-records",
      "good-to-know": "build-a-model/build-from-your-data/discover-a-model/#limits-of-a-log",
      "prepare-the-log": "build-a-model/build-from-your-data/discover-a-model/#log-format",
      "read-a-log-from-another-system": "build-a-model/build-from-your-data/log-sources-and-formats/#databases-tables-and-topics",
      "read-a-log-with-several-kinds-of-object": "build-a-model/build-from-your-data/log-sources-and-formats/#object-centric-logs",
      "discover-a-model": "build-a-model/build-from-your-data/discover-a-model/#write-a-model-from-the-log",
      "tune-and-score-the-model": "build-a-model/build-from-your-data/discover-a-model/#tune-the-settings",
      "write-a-payload-without-a-log": "generate-and-send-data/fields-and-values/records-from-sample-or-schema/#start-from-sample-records",
      "how-it-works": "cli/discover/#order-of-the-steps",
      "fields": "cli/discover/#fields",
      "tuning": "cli/discover/#tune-the-settings",
      "stability-and-limits": "build-a-model/build-from-your-data/discover-a-model/#limits-of-a-log",
      "rules-and-limits": "build-a-model/build-from-your-data/discover-a-model/#limits-of-a-log",
      "compare-two-logs": "cli/compare/#read-the-distances",
      "models-from-sample-records": "generate-and-send-data/fields-and-values/records-from-sample-or-schema/#start-from-sample-records"
    },
    "build-a-model/": {
      "find-what-happens-in-your-process": "build-a-model/#pages-by-group",
      "all-parts-and-their-names": "build-a-model/#terms",
      "what-it-is": "build-a-model/#terms",
      "how-to-use-it": "build-a-model/#pages-by-group",
      "how-it-works": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run"
    },
    "build-a-model/stock/stores-and-containers/": {
      "example-filtered-inventory": "build-a-model/stock/stores-and-containers/#example-couriers-for-two-areas",
      "what-you-can-measure": "build-a-model/stock/stores-and-containers/#statistics",
      "how-it-is-served": "build-a-model/stock/stores-and-containers/#order-of-service",
      "declare-them": "build-a-model/stock/stores-and-containers/#declare-them",
      "rank-the-waiting-gets-and-puts": "build-a-model/stock/advanced-stores/#order-of-service",
      "custom-store-and-container-types": "build-a-model/stock/advanced-stores/#custom-store-types",
      "registry-paths-readings-and-conditions": "build-a-model/stock/advanced-stores/#read-the-content",
      "how-it-works": "build-a-model/stock/stores-and-containers/#order-of-service",
      "under-live-changes": "build-a-model/stock/stores-and-containers/#change-the-stock-during-a-run",
      "stability-and-limits": "build-a-model/stock/stores-and-containers/#order-of-service",
      "example-fuel-dock": "build-a-model/stock/advanced-stores/#example-loading-lane"
    },
    "build-a-model/custom-logic-in-code/custom-resource-types/": {
      "write-a-resource-class": "build-a-model/custom-logic-in-code/custom-resource-types/#make-the-resource",
      "write-your-own-resource": "build-a-model/custom-logic-in-code/custom-resource-types/#make-the-resource",
      "what-you-can-change": "build-a-model/custom-logic-in-code/custom-resource-types/#methods-to-override",
      "how-it-works": "build-a-model/custom-logic-in-code/custom-resource-types/#methods-to-override",
      "how-to-use-it": "build-a-model/custom-logic-in-code/custom-resource-types/#make-the-resource"
    },
    "build-a-model/resources-and-queues/hold-several-resources/": {
      "example-competing-resources": "build-a-model/resources-and-queues/hold-several-resources/#example-pickers-and-benches",
      "take-two-at-once-or-hand-one-on": "build-a-model/resources-and-queues/hold-several-resources/#request-several-resources",
      "always-take-them-in-the-same-order": "build-a-model/resources-and-queues/hold-several-resources/#avoid-deadlock",
      "little-room-between-two-machines": "build-a-model/resources-and-queues/hold-several-resources/#blocking-and-finite-buffers",
      "several-resources": "build-a-model/resources-and-queues/hold-several-resources/#request-several-resources",
      "how-to-use-it": "build-a-model/resources-and-queues/hold-several-resources/#request-several-resources",
      "how-it-works": "build-a-model/resources-and-queues/hold-several-resources/#avoid-deadlock"
    },
    "build-a-model/resources-and-queues/priority-and-urgent-orders/": {
      "rank-the-line-by-an-expression": "build-a-model/resources-and-queues/priority-and-urgent-orders/#rank-the-queue-by-an-expression",
      "read-who-holds-a-unit": "build-a-model/resources-and-queues/priority-and-urgent-orders/#read-the-users-of-a-resource",
      "breakdowns": "build-a-model/resources-and-queues/model-breakdowns/#give-the-resource-a-breakdown",
      "how-it-works": "build-a-model/resources-and-queues/priority-and-urgent-orders/#preemption"
    },
    "build-a-model/stock/advanced-stores/": {
      "add-without-waiting": "build-a-model/stock/advanced-stores/#overflow",
      "who-is-served-first": "build-a-model/stock/advanced-stores/#order-of-service",
      "ask-what-is-inside": "build-a-model/stock/advanced-stores/#read-the-content",
      "write-your-own-type": "build-a-model/stock/advanced-stores/#custom-store-types",
      "example-fuel-dock": "build-a-model/stock/advanced-stores/#example-loading-lane"
    },
    "build-a-model/resources-and-queues/add-resources-mid-run/": {
      "declare-the-resource-with-no-units-instead": "build-a-model/resources-and-queues/add-resources-mid-run/#declare-the-resource-with-no-units",
      "keep-the-resources-in-a-mapping": "build-a-model/resources-and-queues/add-resources-mid-run/#create-the-resource-in-a-process",
      "register-a-parameter-for-the-new-resource": "build-a-model/resources-and-queues/add-resources-mid-run/#create-the-resource-in-a-process",
      "create-the-resource-and-add-it": "build-a-model/resources-and-queues/add-resources-mid-run/#create-the-resource-in-a-process",
      "start-work-on-the-new-resource": "build-a-model/resources-and-queues/add-resources-mid-run/#create-the-resource-in-a-process"
    },
    "build-a-model/resources-and-queues/individual-workers/": {
      "who-takes-the-next-order": "build-a-model/resources-and-queues/individual-workers/#selection-of-a-unit",
      "good-to-know": "build-a-model/resources-and-queues/individual-workers/#rules-and-limits",
      "example-open-orders": "build-a-model/time-and-run-control/start-with-open-work/#example-open-orders"
    },
    "build-a-model/resources-and-queues/units-and-queues/": {
      "order-of-grants": "build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release",
      "how-a-unit-is-given-out": "build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release",
      "named-units": "build-a-model/resources-and-queues/individual-workers/#speeds-and-working-hours",
      "skills": "build-a-model/resources-and-queues/individual-workers/#skills",
      "cancel-and-release": "build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release",
      "make-a-family-of-resources": "build-a-model/resources-and-queues/units-and-queues/#several-resources-of-one-kind",
      "registry-paths-and-readings": "build-a-model/resources-and-queues/units-and-queues/#parameters-and-readings",
      "under-live-changes": "build-a-model/resources-and-queues/units-and-queues/#change-the-capacity-during-a-run",
      "how-it-works": "build-a-model/resources-and-queues/units-and-queues/#grant-cancel-and-release",
      "stability-and-limits": "build-a-model/resources-and-queues/units-and-queues/#change-the-capacity-during-a-run",
      "example-open-orders": "build-a-model/time-and-run-control/start-with-open-work/#example-open-orders"
    },
    "build-a-model/custom-logic-in-code/external-decisions/": {
      "ask-a-function": "build-a-model/custom-logic-in-code/external-decisions/#decisions-from-a-function",
      "ask-a-program-over-kafka": "build-a-model/custom-logic-in-code/external-decisions/#decisions-over-kafka",
      "how-long-does-the-run-wait": "build-a-model/custom-logic-in-code/external-decisions/#timeouts-and-pacing",
      "repeat-the-decisions-of-a-run": "build-a-model/custom-logic-in-code/external-decisions/#replay-recorded-decisions",
      "write-your-own-source": "build-a-model/custom-logic-in-code/external-decisions/#custom-decision-source",
      "good-to-know": "build-a-model/custom-logic-in-code/external-decisions/#rules-and-limits",
      "how-it-works": "build-a-model/custom-logic-in-code/external-decisions/#timeouts-and-pacing",
      "set-the-limits-of-a-source": "build-a-model/custom-logic-in-code/external-decisions/#timeouts-and-pacing",
      "stability-and-limits": "build-a-model/custom-logic-in-code/external-decisions/#rules-and-limits"
    },
    "build-a-model/custom-logic-in-code/processes/": {
      "example-process-interaction": "build-a-model/waiting-and-signals/signals-and-waiting/#example-courier-and-gifts",
      "list-active-processes": "build-a-model/waiting-and-signals/actions-on-events/#read-what-a-task-is-doing",
      "see-what-runs-now": "build-a-model/waiting-and-signals/actions-on-events/#read-what-a-task-is-doing",
      "how-it-works": "build-a-model/custom-logic-in-code/processes/#what-a-process-can-do",
      "stability-and-limits": "build-a-model/custom-logic-in-code/processes/#a-process"
    },
    "build-a-model/tasks-and-routes/failures-and-errors/": {
      "when-nobody-handles-it": "build-a-model/tasks-and-routes/failures-and-errors/#unhandled-failures",
      "errors-you-can-catch": "build-a-model/tasks-and-routes/failures-and-errors/#error-classes",
      "failures": "build-a-model/tasks-and-routes/failures-and-errors/#let-a-task-fail",
      "declare-a-failure": "build-a-model/tasks-and-routes/failures-and-errors/#let-a-task-fail",
      "handle-a-failure-nobody-handles": "build-a-model/tasks-and-routes/failures-and-errors/#unhandled-failures",
      "how-it-works": "build-a-model/tasks-and-routes/failures-and-errors/#let-a-task-fail"
    },
    "build-a-model/waiting-and-signals/signals-and-waiting/": {
      "wait-for-the-first-or-for-all": "build-a-model/waiting-and-signals/wait-for-one-or-all/#wait-for-the-first",
      "what-can-a-task-wait-for": "build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions",
      "signals-that-happen-once-and-signals-that-repeat": "build-a-model/waiting-and-signals/signals-and-waiting/#one-time-and-repeating-signals",
      "give-values-to-a-child-flow-and-get-some-back": "build-a-model/waiting-and-signals/signals-and-waiting/#pass-values-to-and-from-a-child-flow",
      "wait-for-work-that-already-runs": "build-a-model/waiting-and-signals/signals-and-waiting/#wait-for-a-running-process",
      "start-work-and-do-not-wait": "build-a-model/waiting-and-signals/signals-and-waiting/#start-a-process-without-waiting",
      "good-to-know": "build-a-model/waiting-and-signals/signals-and-waiting/#rules-and-limits",
      "wait-signals-and-child-flows": "build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions",
      "one-shot-signals": "build-a-model/waiting-and-signals/signals-and-waiting/#one-time-and-repeating-signals",
      "park-a-task-until-another-resumes-it": "build-a-model/waiting-and-signals/advanced-waiting/#park-a-task-until-another-resumes-it",
      "wait-for-a-computed-number-of-branches": "build-a-model/waiting-and-signals/advanced-waiting/#wait-for-a-computed-number-of-branches",
      "name-an-event-and-cancel-it": "build-a-model/waiting-and-signals/advanced-waiting/#name-an-event-and-cancel-it",
      "pick-a-member-of-a-family": "build-a-model/waiting-and-signals/advanced-waiting/#pick-a-member-of-a-family",
      "start-a-flow-without-waiting": "build-a-model/waiting-and-signals/signals-and-waiting/#start-a-process-without-waiting",
      "be-told-when-a-flow-ends": "build-a-model/waiting-and-signals/actions-on-events/#end-of-a-flow",
      "actions-when-an-event-happens": "build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task",
      "stability-and-limits": "build-a-model/waiting-and-signals/signals-and-waiting/#rules-and-limits",
      "how-it-works": "build-a-model/waiting-and-signals/signals-and-waiting/#rules-and-limits"
    },
    "build-a-model/tasks-and-routes/tasks/": {
      "reneging": "build-a-model/resources-and-queues/leave-or-skip-a-queue/#leave-after-a-wait-and-refuse-to-join",
      "leave-the-line": "build-a-model/resources-and-queues/leave-or-skip-a-queue/#leave-after-a-wait-and-refuse-to-join",
      "what-a-task-does-step-by-step": "build-a-model/tasks-and-routes/tasks/#steps-of-a-task",
      "what-run-does": "build-a-model/time-and-run-control/drive-a-run-from-python/#steps-of-run",
      "what-apptask-does": "build-a-model/tasks-and-routes/tasks/#steps-of-a-task",
      "stability-and-limits": "build-a-model/tasks-and-routes/tasks/#steps-of-a-task",
      "how-it-works": "build-a-model/tasks-and-routes/tasks/#steps-of-a-task"
    },
    "build-a-model/when-things-happen/replay-recorded-arrivals/": {
      "example-local-replay": "learn/inputs/local-replay/#example-local-replay",
      "start-an-entity-from-each-message": "run-live/receive-messages/#messages-that-start-orders",
      "how-it-works": "build-a-model/when-things-happen/replay-recorded-arrivals/#rules-and-limits",
      "stability-and-limits": "build-a-model/when-things-happen/replay-recorded-arrivals/#rules-and-limits"
    },
    "build-a-model/ways-to-write-it/yaml-blueprints/": {
      "look-before-you-run": "build-a-model/ways-to-write-it/yaml-blueprints/#preview-a-run",
      "when-something-is-wrong": "build-a-model/ways-to-write-it/yaml-blueprints/#error-messages",
      "values-that-change": "build-a-model/ways-to-write-it/yaml-blueprints/#generated-values",
      "add-python-where-you-need-it": "build-a-model/ways-to-write-it/yaml-blueprints/#python-functions",
      "look-things-up": "build-a-model/ways-to-write-it/yaml-blueprints/#more-about-blueprints",
      "names-an-expression-reads": "build-a-model/ways-to-write-it/expressions/#names",
      "how-it-works": "build-a-model/ways-to-write-it/yaml-blueprints/#order-of-the-checks",
      "generated-values": "build-a-model/ways-to-write-it/yaml-blueprints/#generated-values",
      "preview-the-records": "cli/run/#print-every-record",
      "run-on-your-own-environment": "build-a-model/custom-logic-in-code/call-python-from-yaml/#use-your-own-environment",
      "security": "build-a-model/ways-to-write-it/yaml-blueprints/#python-functions",
      "include-a-file": "build-a-model/ways-to-write-it/yaml-blueprints/#split-a-long-file",
      "settings-per-environment": "build-a-model/ways-to-write-it/yaml-blueprints/#use-one-file-in-several-places",
      "stability-and-limits": "build-a-model/ways-to-write-it/yaml-blueprints/#error-messages"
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
      "networks-and-bottlenecks": "cli/explain/#read-a-network-of-tasks",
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
    "examples/": {
      "retail-records-go-to-postgresql-kafka-and-parquet": "examples/ready-made-data-sets/shops-and-customers/#retail-records-to-three-sinks",
      "a-film-rental-store-films-customers-rentals-payments-and-returns": "examples/ready-made-data-sets/shops-and-customers/#a-film-rental-store",
      "auction-streams-people-auctions-and-bids": "examples/ready-made-data-sets/shops-and-customers/#auctions-and-bids",
      "each-order-carries-the-tier-of-the-customer-who-placed-it": "examples/ready-made-data-sets/shops-and-customers/#orders-with-the-customers-tier",
      "a-shopper-keeps-adding-items-to-a-cart-then-pays-or-abandons-it": "examples/ready-made-data-sets/shops-and-customers/#carts-paid-or-abandoned",
      "visitors-drop-out-at-each-step-of-a-signup-funnel": "examples/ready-made-data-sets/shops-and-customers/#a-sign-up-funnel",
      "a-customer-tables-changes-are-written-to-kafka-and-each-delete-is-a-tombstone": "examples/ready-made-data-sets/shops-and-customers/#customer-changes-with-deletes",
      "a-stolen-card-makes-three-large-payments-seconds-after-a-normal-one": "examples/ready-made-data-sets/payments-and-bets/#a-stolen-card",
      "each-bet-is-settled-after-the-match-and-a-winner-is-paid-the-stake-times-the-odds": "examples/ready-made-data-sets/payments-and-bets/#bets-and-payouts",
      "stock-queries-read-the-latest-level-of-each-product": "examples/ready-made-data-sets/stock-trips-and-traces/#stock-levels-and-queries",
      "taxi-rides-with-a-pickup-a-drop-off-a-distance-and-a-fare": "examples/ready-made-data-sets/stock-trips-and-traces/#taxi-rides",
      "each-request-becomes-a-trace-of-nested-spans-and-each-child-span-names-its-parent": "examples/ready-made-data-sets/stock-trips-and-traces/#traces-of-nested-spans",
      "a-table-for-group-by-benchmarks": "examples/ready-made-data-sets/training-and-test-data/#a-table-for-group-by-tests",
      "messages-and-reviews-with-a-known-intent-or-sentiment": "examples/ready-made-data-sets/training-and-test-data/#messages-and-reviews-with-labels",
      "a-point-in-time-training-set-feature-records-and-the-label-that-follows-each": "examples/ready-made-data-sets/training-and-test-data/#a-point-in-time-training-set",
      "orders-wait-in-a-queue-when-all-packers-are-busy": "examples/ready-made-data-sets/queues-and-machines/#orders-wait-for-busy-packers",
      "a-machine-slows-down-as-it-wears-then-is-repaired": "examples/ready-made-data-sets/queues-and-machines/#a-machine-slows-as-it-wears",
      "capacity-drops-to-one-at-20-seconds-and-the-queue-grows": "examples/ready-made-data-sets/queues-and-machines/#capacity-drops-the-queue-grows",
      "callers-hang-up-when-they-wait-for-an-agent-for-longer-than-they-will-tolerate": "examples/ready-made-data-sets/queues-and-machines/#callers-hang-up",
      "urgent-support-tickets-are-served-before-older-tickets-of-lower-priority": "examples/ready-made-data-sets/queues-and-machines/#urgent-tickets-first",
      "an-audit-that-finds-an-issue-needs-a-follow-up-which-waits-for-the-same-two-auditors": "examples/ready-made-data-sets/queues-and-machines/#audits-and-follow-ups",
      "services-for-the-examples": "get-started/local-services/#start-the-services-of-an-example",
      "starting-a-profile": "get-started/local-services/#start-the-services-of-an-example",
      "endpoints-these-profiles-publish": "get-started/local-services/#connect-to-a-service"
    },
    "ai/agent-skill/": {
      "draft-from-a-description": "ai/draft-a-model/#prompt"
    },
    "ai/": {
      "other-ways-to-teach-an-assistant": "ai/#documentation-as-plain-text",
      "install-the-skill": "ai/plugin/#install-the-plugin",
      "check-the-install": "ai/plugin/#check-the-install",
      "tasks": "ai/agent-skill/#tasks"
    },
    "reference/yaml-keys/": {
      "running-a-blueprint": "cli/run/#print-every-record",
      "include-a-file": "build-a-model/ways-to-write-it/yaml-blueprints/#split-a-long-file",
      "security": "build-a-model/ways-to-write-it/yaml-blueprints/#python-functions",
      "resources-stores-and-containers": "reference/yaml-keys/#resources",
      "services-and-arrivals": "reference/yaml-keys/#services",
      "arrivals-and-services": "reference/yaml-keys/#arrivals",
      "ingress-and-egress": "reference/yaml-keys/#ingress",
      "changes-during-a-run": "reference/yaml-keys/#scenario",
      "statistics-and-sinks": "reference/yaml-keys/#stats"
    },
    "learn/concepts/a-simulation-study/": {
      "aic-and-the-ks-test": "cli/fit/#aic-and-the-ks-test"
    },
    "learn/concepts/queueing-basics/": {
      "pollaczek-khinchine-formula": "learn/concepts/queueing-basics/#variation-lengthens-waits"
    },
    "learn/first-model/first-simulation/": {
      "write-a-test": "learn/studies/checking-a-model/#automate-the-checks",
      "say-what-an-order-does": "learn/first-model/first-simulation/#write-the-task",
      "run-it": "learn/first-model/first-simulation/#run-the-model",
      "how-long-an-order-waits": "learn/first-model/first-simulation/#read-the-mean-wait",
      "keep-the-answer-as-a-test": "learn/studies/checking-a-model/#automate-the-checks",
      "test-the-model": "learn/studies/checking-a-model/#automate-the-checks",
      "what-you-get-and-why": "learn/first-model/first-simulation/#read-the-mean-wait",
      "what-you-add": "learn/first-model/first-simulation/#describe-the-shop"
    },
    "learn/first-model/queues-and-capacity/": {
      "work-out-the-load": "learn/first-model/queues-and-capacity/#calculate-the-load",
      "three-packers-are-enough": "learn/first-model/queues-and-capacity/#compare-with-three-packers",
      "explain-the-load": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run",
      "networks-and-bottlenecks": "cli/explain/#read-a-network-of-tasks",
      "tuning": "cli/explain/#desflow-explain",
      "run-it-with-more-packers": "learn/first-model/queues-and-capacity/#compare-with-three-packers",
      "waits-near-full-use": "learn/first-model/queues-and-capacity/#calculate-the-load",
      "find-the-bottleneck": "learn/first-model/queues-and-capacity/#check-the-load-before-a-run"
    },
    "build-a-model/resources-and-queues/": {
      "declare-a-resource": "build-a-model/resources-and-queues/units-and-queues/#declare-a-resource",
      "read-the-queue-and-users": "build-a-model/resources-and-queues/units-and-queues/#read-the-queue-and-users",
      "find-your-page": "build-a-model/resources-and-queues/#pages",
      "how-it-works": "build-a-model/resources-and-queues/#pages",
      "how-to-use-it": "build-a-model/resources-and-queues/#pages",
      "pages-in-this-section": "build-a-model/resources-and-queues/#pages",
      "task-priority": "build-a-model/resources-and-queues/priority-and-urgent-orders/#task-priority",
      "preemption": "build-a-model/resources-and-queues/priority-and-urgent-orders/#preemption",
      "several-resources": "build-a-model/resources-and-queues/hold-several-resources/#request-several-resources",
      "breakdowns": "build-a-model/resources-and-queues/model-breakdowns/#give-the-resource-a-breakdown",
      "custom-resource-types": "build-a-model/custom-logic-in-code/custom-resource-types/#custom-resource-types",
      "example-interruptions": "build-a-model/resources-and-queues/priority-and-urgent-orders/#example-interruptions",
      "example-competing-resources": "build-a-model/resources-and-queues/hold-several-resources/#example-pickers-and-benches"
    },
    "examples/complete-models/parquet-history-kafka-live/": {
      "get-two-details-right": "examples/complete-models/parquet-history-kafka-live/#split-the-records-at-go-live",
      "why-one-run-rather-than-two": "run-live/speed-and-pacing/#go-live",
      "how-the-three-settings-fit-together": "run-live/speed-and-pacing/#go-live",
      "two-details-to-get-right": "examples/complete-models/parquet-history-kafka-live/#split-the-records-at-go-live",
      "what-the-run-logs": "examples/complete-models/parquet-history-kafka-live/#what-it-writes",
      "low-level-api": "run-live/speed-and-pacing/#go-live"
    },
    "build-a-model/tasks-and-routes/": {
      "find-your-page": "build-a-model/tasks-and-routes/#pages",
      "how-it-works": "build-a-model/tasks-and-routes/#one-task-in-eight-steps",
      "how-to-use-it": "build-a-model/tasks-and-routes/#pages",
      "pages-in-this-section": "build-a-model/tasks-and-routes/#pages",
      "a-process": "build-a-model/custom-logic-in-code/processes/#a-process",
      "processes-and-the-low-level-api": "build-a-model/custom-logic-in-code/processes/#what-a-process-can-do",
      "wait-signals-and-child-flows": "build-a-model/waiting-and-signals/signals-and-waiting/#wait-conditions",
      "one-shot-signals": "build-a-model/waiting-and-signals/signals-and-waiting/#one-time-and-repeating-signals",
      "start-a-flow-without-waiting": "build-a-model/waiting-and-signals/signals-and-waiting/#start-a-process-without-waiting",
      "be-told-when-a-flow-ends": "build-a-model/waiting-and-signals/actions-on-events/#end-of-a-flow",
      "actions-when-an-event-happens": "build-a-model/waiting-and-signals/actions-on-events/#actions-at-the-end-of-a-task",
      "failures": "build-a-model/tasks-and-routes/failures-and-errors/#let-a-task-fail",
      "example-process-interaction": "build-a-model/waiting-and-signals/signals-and-waiting/#example-courier-and-gifts",
      "example-process-events": "build-a-model/waiting-and-signals/signals-and-waiting/#example-process-events"
    },
    "build-a-model/time-and-run-control/": {
      "find-your-page": "build-a-model/time-and-run-control/#pages",
      "how-it-works": "build-a-model/time-and-run-control/#three-clocks",
      "stability-and-limits": "build-a-model/time-and-run-control/#three-clocks",
      "what-it-is": "build-a-model/time-and-run-control/#three-clocks",
      "logical-start-time": "build-a-model/time-and-run-control/#logical-start-time",
      "time-zone": "build-a-model/time-and-run-control/#time-zone",
      "factor": "run-live/speed-and-pacing/#factor",
      "go-live": "run-live/speed-and-pacing/#go-live",
      "lag": "run-live/speed-and-pacing/#lag",
      "strict-pacing": "run-live/speed-and-pacing/#strict-pacing",
      "warm-up": "build-a-model/time-and-run-control/start-end-and-warm-up/#warm-up",
      "initial-time": "build-a-model/time-and-run-control/start-end-and-warm-up/#initial-time",
      "run-length": "build-a-model/time-and-run-control/start-end-and-warm-up/#end-after-a-time",
      "stop-early": "build-a-model/time-and-run-control/start-end-and-warm-up/#stop-early",
      "drain": "build-a-model/time-and-run-control/start-end-and-warm-up/#drain",
      "step-and-peek": "build-a-model/time-and-run-control/drive-a-run-from-python/#step-and-peek",
      "run-in-segments": "build-a-model/time-and-run-control/drive-a-run-from-python/#run-in-segments",
      "example-end-conditions": "build-a-model/time-and-run-control/start-end-and-warm-up/#example-end-conditions"
    },
    "run-a-study/compare-designs/run-experiments/": {
      "run-it": "run-a-study/compare-designs/run-experiments/#run-an-experiment",
      "same-customers-for-everyone": "run-a-study/compare-designs/run-experiments/#common-random-numbers",
      "search-for-the-best-setting": "run-a-study/compare-designs/search-and-calibrate/#search-for-the-best-setting",
      "fit-a-model-to-observed-values": "run-a-study/compare-designs/search-and-calibrate/#fit-a-model-to-observed-values",
      "pairing-and-random-streams": "run-a-study/compare-designs/run-experiments/#common-random-numbers",
      "how-it-works": "run-a-study/compare-designs/run-experiments/#common-random-numbers",
      "stability-and-limits": "run-a-study/compare-designs/run-experiments/#all-settings",
      "reading-the-results": "run-a-study/compare-designs/run-experiments/#run-an-experiment",
      "compare-designs": "run-a-study/compare-designs/experiment-results/#compare-designs",
      "check-results": "run-a-study/compare-designs/experiment-results/#check-results",
      "compare-with-observed-values": "run-a-study/compare-designs/experiment-results/#compare-with-observed-values",
      "files": "run-a-study/compare-designs/experiment-results/#files",
      "read-the-report": "run-a-study/compare-designs/experiment-results/#read-the-report"
    },
    "build-a-model/tasks-and-routes/task-flow-routing-rework/": {
      "always-the-same-next-task": "build-a-model/tasks-and-routes/task-flow-routing-rework/#fixed-next-task",
      "choose-by-a-rule": "build-a-model/tasks-and-routes/task-flow-routing-rework/#route-by-a-condition",
      "choose-at-random": "build-a-model/tasks-and-routes/task-flow-routing-rework/#route-at-random",
      "properties-of-an-order": "build-a-model/tasks-and-routes/task-flow-routing-rework/#attributes-of-an-entity",
      "follow-one-order": "build-a-model/tasks-and-routes/task-flow-routing-rework/#trace-one-entity",
      "read-what-the-task-before-did": "build-a-model/tasks-and-routes/task-flow-routing-rework/#read-the-previous-task",
      "good-to-know": "build-a-model/tasks-and-routes/task-flow-routing-rework/#rules-and-limits",
      "record-key-and-fields": "generate-and-send-data/fields-and-values/values-and-records/#record-keys",
      "values-a-task-draws": "generate-and-send-data/fields-and-values/values-and-records/#draw-a-value-once-and-use-it-again",
      "read-earlier-records": "generate-and-send-data/fields-and-values/values-and-records/#use-a-value-from-an-earlier-record",
      "carry-values-and-switch-arrivals": "generate-and-send-data/fields-and-values/values-and-records/#pass-a-value-to-later-tasks",
      "choose-the-next-task": "build-a-model/tasks-and-routes/task-flow-routing-rework/#route-by-a-condition",
      "weights": "build-a-model/tasks-and-routes/task-flow-routing-rework/#route-at-random",
      "attributes": "build-a-model/tasks-and-routes/task-flow-routing-rework/#attributes-of-an-entity",
      "upstream": "build-a-model/tasks-and-routes/task-flow-routing-rework/#read-the-previous-task",
      "how-it-works": "build-a-model/ways-to-write-it/expressions/#names",
      "stability-and-limits": "build-a-model/tasks-and-routes/task-flow-routing-rework/#rules-and-limits",
      "entity-key": "generate-and-send-data/fields-and-values/values-and-records/#record-keys"
    },
    "build-a-model/when-things-happen/arrivals-and-services/": {
      "replay": "build-a-model/when-things-happen/replay-recorded-arrivals/#replay",
      "change-the-times-during-a-run": "run-live/change-values-live/#effect-of-a-change",
      "which-distribution": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "mistakes-desflow-finds": "build-a-model/when-things-happen/arrivals-and-services/#validation",
      "start-entities": "build-a-model/when-things-happen/start-entities/#ways-to-start-entities",
      "how-to-use-it": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "how-it-works": "build-a-model/when-things-happen/arrivals-and-services/#each-distribution-has-its-own-random-numbers",
      "seeding": "build-a-model/when-things-happen/arrivals-and-services/#repeat-a-run",
      "durations": "build-a-model/when-things-happen/arrivals-and-services/#write-times-as-durations",
      "under-live-changes": "run-live/change-values-live/#effect-of-a-change",
      "stability-and-limits": "build-a-model/when-things-happen/arrivals-and-services/#validation",
      "exponential": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "normal": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "truncated-normal": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "lognormal": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "constant": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "uniform": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "triangular": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "gamma": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "weibull": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "empirical": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "poisson": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution",
      "geometric": "build-a-model/when-things-happen/arrivals-and-services/#choose-a-distribution"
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
      "see-it-coming": "learn/first-model/end-conditions/#check-the-load-before-the-run",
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
      "write-events-and-labels-apart": "test-your-systems/test-an-alert/#plant-a-rush-of-orders",
      "compare-with-an-hour-without-the-jam": "learn/running-live/live-changes/#compare-with-a-run-without-the-fault",
      "waits-outlast-the-fault": "learn/running-live/live-changes/#recovery-after-the-fault",
      "send-it-live": "run-live/receive-messages/#kafka",
      "run-in-real-time": "run-live/receive-messages/#kafka",
      "separate-events-and-labels": "test-your-systems/test-an-alert/#plant-a-rush-of-orders",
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
      "effect-on-standard-orders": "learn/shop-logic/priorities/#effect-on-regular-orders",
      "let-express-orders-go-first": "learn/shop-logic/priorities/#set-a-priority",
      "know-what-it-costs-in-a-busy-shop": "learn/shop-logic/priorities/#effect-on-regular-orders",
      "order-the-queue": "learn/shop-logic/priorities/#set-a-priority",
      "give-express-orders-priority": "learn/shop-logic/priorities/#set-a-priority",
      "starvation": "learn/shop-logic/priorities/#effect-on-regular-orders"
    },
    "learn/shop-logic/process-interaction/": {
      "let-the-courier-send-a-signal": "learn/shop-logic/process-interaction/#fire-the-signal",
      "wait-for-the-courier-or-the-limit": "learn/shop-logic/process-interaction/#wait-with-a-time-limit",
      "a-signal": "learn/shop-logic/process-interaction/#fire-the-signal",
      "wait-for-the-first-of-two": "learn/shop-logic/process-interaction/#wait-with-a-time-limit"
    },
    "learn/studies/checking-a-model/": {
      "verification-and-validation": "learn/studies/checking-a-model/#checking-a-model",
      "read-the-trace": "learn/studies/checking-a-model/#trace-fixed-inputs",
      "work-a-case-by-hand": "learn/studies/checking-a-model/#trace-fixed-inputs",
      "compare-with-a-hand-calculation": "learn/studies/checking-a-model/#trace-fixed-inputs",
      "check-the-statistics-against-each-other": "learn/studies/checking-a-model/#check-against-theory",
      "check-against-a-formula": "learn/studies/checking-a-model/#check-against-theory",
      "push-to-the-extremes": "learn/studies/checking-a-model/#test-extreme-values",
      "check-it-against-theory": "learn/studies/checking-a-model/#check-against-theory",
      "compare-with-the-real-shop": "learn/studies/checking-a-model/#compare-with-observed-data",
      "keep-the-checks": "learn/studies/checking-a-model/#automate-the-checks",
      "littles-law": "learn/studies/checking-a-model/#check-against-theory",
      "queueing-formulas-with-explain": "learn/studies/checking-a-model/#check-against-theory",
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
    "run-a-study/check-the-model/check-against-theory/": {
      "read-a-model-with-opening-hours": "cli/explain/#read-a-model-with-opening-hours",
      "read-a-network-of-tasks": "cli/explain/#read-a-network-of-tasks",
      "verify-it": "run-a-study/check-the-model/check-against-theory/#verify-the-model",
      "when-the-formulas-do-not-apply": "run-a-study/check-the-model/check-against-theory/#limits-of-the-formulas",
      "read-a-difference": "run-a-study/check-the-model/check-against-theory/#check-the-result"
    },
    "generate-and-send-data/size-and-speed/tune-performance/": {
      "measured-speed": "reference/performance/speed-figures/#kafka",
      "how-far-one-run-goes": "generate-and-send-data/size-and-speed/tune-performance/#limits-of-one-run",
      "measurements": "generate-and-send-data/size-and-speed/tune-performance/#settings-of-a-fast-run"
    },
    "build-a-model/custom-logic-in-code/call-python-from-yaml/": {
      "look-for-a-key-first": "build-a-model/custom-logic-in-code/call-python-from-yaml/#check-for-a-yaml-key",
      "when-to-use-it": "build-a-model/custom-logic-in-code/call-python-from-yaml/#check-for-a-yaml-key",
      "how-a-reference-is-resolved": "build-a-model/custom-logic-in-code/call-python-from-yaml/#call-outside-code-during-a-run"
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
      "metrics": "server/backup-upgrade-monitoring/#server-metrics",
      "traces-of-the-entities": "server/backup-upgrade-monitoring/#alert-rule"
    },
    "server/docker/": {
      "start-the-server": "server/docker/#start-one-container",
      "move-to-a-new-version": "server/backup-upgrade-monitoring/#upgrade"
    },
    "run-a-study/measure-one-run/analyse-the-event-log/": {
      "read-them-back": "run-a-study/measure-one-run/analyse-the-event-log/#read-the-events"
    },
    "get-started/installation/": {
      "services-for-the-examples": "get-started/local-services/#start-the-services-of-an-example"
    },
    "generate-and-send-data/kafka/json-schema-protobuf-glue/": {
      "json-schema": "generate-and-send-data/kafka/json-schema-protobuf-glue/#describe-the-record-in-json-schema",
      "protobuf": "generate-and-send-data/kafka/json-schema-protobuf-glue/#describe-the-record-in-protobuf"
    },
    "generate-and-send-data/kafka/connect-to-secure-kafka/": {
      "aws-msk-iam": "generate-and-send-data/kafka/connect-to-secure-kafka/#connect-to-aws-msk"
    },
    "generate-and-send-data/kafka/avro-and-schema-registry/": {
      "registry-connection": "generate-and-send-data/kafka/connect-to-secure-kafka/#connect-to-a-secured-schema-registry",
      "or-write-the-schema-by-hand": "generate-and-send-data/kafka/avro-and-schema-registry/#use-an-existing-schema"
    },
    "generate-and-send-data/write-records-out/files-s3-and-cloud-storage/": {
      "what-is-in-a-row": "generate-and-send-data/write-records-out/files-s3-and-cloud-storage/#row-format",
      "read-the-files-back": "generate-and-send-data/write-records-out/files-s3-and-cloud-storage/#read-the-files"
    },
    "generate-and-send-data/write-records-out/write-to-iceberg-tables/": {
      "read-the-table-back": "generate-and-send-data/write-records-out/write-to-iceberg-tables/#read-the-table"
    },
    "build-a-model/ways-to-write-it/when-to-use-which-form/": {
      "you-need-data-not-a-process": "build-a-model/ways-to-write-it/when-to-use-which-form/#data-without-a-process",
      "you-want-one-yaml-file": "build-a-model/ways-to-write-it/when-to-use-which-form/#one-yaml-file-for-the-whole-model",
      "you-start-from-an-event-log": "build-a-model/ways-to-write-it/when-to-use-which-form/#a-model-from-an-event-log",
      "you-rank-or-score-things": "build-a-model/ways-to-write-it/when-to-use-which-form/#ranking-and-scoring",
      "you-need-a-loop-and-work-out-where-it-ends": "build-a-model/ways-to-write-it/when-to-use-which-form/#loops-with-a-calculated-end",
      "you-need-more-than-the-last-value": "build-a-model/ways-to-write-it/when-to-use-which-form/#more-than-the-last-value",
      "your-rules-keep-growing": "build-a-model/ways-to-write-it/when-to-use-which-form/#rules-that-grow-in-number"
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
  // The lists of a class had anchors of their own, such as `<class>-functions`
  anchor = anchor.replace(/^(desflow\..*)-(attributes|functions)$/, "$1");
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
