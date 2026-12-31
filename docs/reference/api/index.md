# Python API

Every class and function that you can import, with its arguments. Most models need one of them: [`SimulationContext`](model.md#desflow.SimulationContext). [Builder API](../../build-a-model/ways-to-write-it/builder-api.md) shows how to use it, and [Compatibility Policy](../../about/compatibility.md) says what stays the same in 1.x.

| Page | What it is for |
|---|---|
| [Model Classes](model.md) | Build a model in Python, load one from a file, and control the flow of a task. |
| [Setting Classes](settings.md) | The settings of a task, a signal, a scenario and a run. |
| [Generated Values](values.md) | Payloads and generators for Python code. |
| [Study Functions](studies.md) | Run a model many times, compare designs, and fit measured times. |
| [Explain Functions](explain.md) | Work out how busy a model will be, without a run. |
| [Environment](environment.md) | The clock, the registry of parameters, and the records. |
| [Resource Classes](resources.md) | Resources, containers and stores, with their requests. |
| [Connector Classes](connectors.md) | Sinks, sources, message formats, and the Kafka helper. |
| [Server Classes](server.md) | The base of a secret store of your own. |

## Errors to Catch

| Error | Is also a | When |
|---|---|---|
| [`BlueprintError`](model.md#desflow.blueprint.BlueprintError) | `ValueError` | a file cannot be loaded. The message has the file and the line |
| [`ValueGenerationError`](values.md#desflow.values.ValueGenerationError) | `ValueError` | a generator cannot give its value during a run |
| [`TaskFailed`](model.md#desflow.TaskFailed) | | a task failed and no `on_fail` handled it |
| [`SignalFailed`](model.md#desflow.SignalFailed) | | a signal failed: a process that waits for it gets the error, and a run raises it when nobody waits, or when the run was to end on that signal |
| [`QueueFull`](resources.md#desflow.resources.QueueFull) | `RuntimeError` | a request comes to a full queue, in the low-level API |
| [`ParamRejected`](environment.md#desflow.ParamRejected) | `ValueError` | `registry.change` refuses a value |
| [`CheckFailed`](studies.md#desflow.CheckFailed) | | a check of an experiment did not hold. Its `result` has all figures |
| [`SchemaRegistryError`](connectors.md#desflow.connectors.egress.kafka.SchemaRegistryError) | `RuntimeError` | the schema registry cannot be reached or refuses |
| [`SerializationError`](connectors.md#desflow.connectors.egress.kafka.SerializationError) | `ValueError` | a record does not fit its schema |

A wrong argument raises `ValueError` or `TypeError`, as in the rest of Python. `RuntimeError` comes from a sink that makes no progress for 30 seconds, and from a run in real time that [falls behind the clock](../../run-live/speed-and-pacing.md#strict-pacing).

**Lost records raise nothing at the end of a run.** A sink that ends with an error raises `RuntimeError`, in `run()` when the next records go to it, and in `flush()`. After a run, look at [`app.env.lost_records`](environment.md#desflow.DynamicRealtimeEnvironment).

## All Names

| Name | Page |
|---|---|
| [`After`](settings.md#desflow.After) | [Setting Classes](settings.md) |
| [`Aggregate`](values.md#desflow.values.Aggregate) | [Generated Values](values.md) |
| [`analyze`](explain.md#desflow.explain.analyze) | [Explain Functions](explain.md) |
| [`ArrivalResult`](explain.md#desflow.explain.ArrivalResult) | [Explain Functions](explain.md) |
| [`BaseDecisions`](connectors.md#desflow.connectors.decisions.base.BaseDecisions) | [Connector Classes](connectors.md) |
| [`BaseEgress`](connectors.md#desflow.connectors.egress.base.BaseEgress) | [Connector Classes](connectors.md) |
| [`BaseIngress`](connectors.md#desflow.connectors.ingress.base.BaseIngress) | [Connector Classes](connectors.md) |
| [`BaseStreamPayload`](environment.md#desflow.models.BaseStreamPayload) | [Environment](environment.md) |
| [`Batch`](settings.md#desflow.Batch) | [Setting Classes](settings.md) |
| [`BlueprintError`](model.md#desflow.blueprint.BlueprintError) | [Model Classes](model.md) |
| [`BoundPayload`](values.md#desflow.values.BoundPayload) | [Generated Values](values.md) |
| [`BreakdownConfig`](environment.md#desflow.BreakdownConfig) | [Environment](environment.md) |
| [`build`](model.md#desflow.blueprint.build.build) | [Model Classes](model.md) |
| [`build_graph`](explain.md#desflow.explain.build_graph) | [Explain Functions](explain.md) |
| [`Cancel`](settings.md#desflow.Cancel) | [Setting Classes](settings.md) |
| [`Candidate`](studies.md#desflow.analysis.Candidate) | [Study Functions](studies.md) |
| [`CapacityConfig`](environment.md#desflow.CapacityConfig) | [Environment](environment.md) |
| [`CapacityRow`](explain.md#desflow.explain.CapacityRow) | [Explain Functions](explain.md) |
| [`ChangeValue`](connectors.md#desflow.ChangeValue) | [Connector Classes](connectors.md) |
| [`Check`](studies.md#desflow.Check) | [Study Functions](studies.md) |
| [`check_model`](model.md#desflow.blueprint.check_model) | [Model Classes](model.md) |
| [`CheckFailed`](studies.md#desflow.CheckFailed) | [Study Functions](studies.md) |
| [`Compare`](studies.md#desflow.Compare) | [Study Functions](studies.md) |
| [`Comparison`](explain.md#desflow.explain.Comparison) | [Explain Functions](explain.md) |
| [`ConfluentAvroDeserializer`](connectors.md#desflow.connectors.ingress.kafka.ConfluentAvroDeserializer) | [Connector Classes](connectors.md) |
| [`ConfluentAvroSerializer`](connectors.md#desflow.connectors.egress.kafka.ConfluentAvroSerializer) | [Connector Classes](connectors.md) |
| [`ConfluentJsonSchemaDeserializer`](connectors.md#desflow.connectors.ingress.kafka.ConfluentJsonSchemaDeserializer) | [Connector Classes](connectors.md) |
| [`ConfluentJsonSchemaSerializer`](connectors.md#desflow.connectors.egress.kafka.ConfluentJsonSchemaSerializer) | [Connector Classes](connectors.md) |
| [`ConfluentProtobufDeserializer`](connectors.md#desflow.connectors.ingress.kafka.ConfluentProtobufDeserializer) | [Connector Classes](connectors.md) |
| [`ConfluentProtobufSerializer`](connectors.md#desflow.connectors.egress.kafka.ConfluentProtobufSerializer) | [Connector Classes](connectors.md) |
| [`ConsoleEgress`](connectors.md#desflow.connectors.egress.local.ConsoleEgress) | [Connector Classes](connectors.md) |
| [`ContainerBase`](resources.md#desflow.ContainerBase) | [Resource Classes](resources.md) |
| [`ContainerConfig`](environment.md#desflow.ContainerConfig) | [Environment](environment.md) |
| [`Control`](studies.md#desflow.Control) | [Study Functions](studies.md) |
| [`Decide`](settings.md#desflow.Decide) | [Setting Classes](settings.md) |
| [`DecisionLog`](connectors.md#desflow.DecisionLog) | [Connector Classes](connectors.md) |
| [`Delay`](connectors.md#desflow.Delay) | [Connector Classes](connectors.md) |
| [`Design`](studies.md#desflow.analysis.Design) | [Study Functions](studies.md) |
| [`DistributionConfig`](environment.md#desflow.DistributionConfig) | [Environment](environment.md) |
| [`Drain`](model.md#desflow.blueprint.Drain) | [Model Classes](model.md) |
| [`Drain`](settings.md#desflow.Drain) | [Setting Classes](settings.md) |
| [`Drop`](connectors.md#desflow.Drop) | [Connector Classes](connectors.md) |
| [`DynamicContainer`](resources.md#desflow.DynamicContainer) | [Resource Classes](resources.md) |
| [`DynamicContainerGet`](resources.md#desflow.resources.DynamicContainerGet) | [Resource Classes](resources.md) |
| [`DynamicContainerPut`](resources.md#desflow.resources.DynamicContainerPut) | [Resource Classes](resources.md) |
| [`DynamicFilterStoreGet`](resources.md#desflow.resources.DynamicFilterStoreGet) | [Resource Classes](resources.md) |
| [`DynamicRealtimeEnvironment`](environment.md#desflow.DynamicRealtimeEnvironment) | [Environment](environment.md) |
| [`DynamicRelease`](resources.md#desflow.resources.DynamicRelease) | [Resource Classes](resources.md) |
| [`DynamicResource`](resources.md#desflow.DynamicResource) | [Resource Classes](resources.md) |
| [`DynamicResourceRequest`](resources.md#desflow.resources.DynamicResourceRequest) | [Resource Classes](resources.md) |
| [`DynamicStore`](resources.md#desflow.DynamicStore) | [Resource Classes](resources.md) |
| [`DynamicStoreGet`](resources.md#desflow.resources.DynamicStoreGet) | [Resource Classes](resources.md) |
| [`DynamicStorePut`](resources.md#desflow.resources.DynamicStorePut) | [Resource Classes](resources.md) |
| [`DynamicValue`](environment.md#desflow.DynamicValue) | [Environment](environment.md) |
| [`Edge`](explain.md#desflow.explain.Edge) | [Explain Functions](explain.md) |
| [`Entity`](model.md#desflow.Entity) | [Model Classes](model.md) |
| [`EventPayload`](environment.md#desflow.EventPayload) | [Environment](environment.md) |
| [`ExperimentResult`](studies.md#desflow.ExperimentResult) | [Study Functions](studies.md) |
| [`ExperimentSpec`](studies.md#desflow.ExperimentSpec) | [Study Functions](studies.md) |
| [`Explanation`](explain.md#desflow.explain.Explanation) | [Explain Functions](explain.md) |
| [`Expression`](model.md#desflow.Expression) | [Model Classes](model.md) |
| [`Fake`](values.md#desflow.values.Fake) | [Generated Values](values.md) |
| [`Faults`](connectors.md#desflow.Faults) | [Connector Classes](connectors.md) |
| [`FileIngress`](connectors.md#desflow.connectors.ingress.file.FileIngress) | [Connector Classes](connectors.md) |
| [`find_warmup`](studies.md#desflow.analysis.find_warmup) | [Study Functions](studies.md) |
| [`Fire`](settings.md#desflow.Fire) | [Setting Classes](settings.md) |
| [`fit_column`](studies.md#desflow.fit_column) | [Study Functions](studies.md) |
| [`FitResult`](studies.md#desflow.FitResult) | [Study Functions](studies.md) |
| [`generator`](values.md#desflow.values.generator) | [Generated Values](values.md) |
| [`GlueAvroDeserializer`](connectors.md#desflow.connectors.ingress.kafka.GlueAvroDeserializer) | [Connector Classes](connectors.md) |
| [`GlueAvroSerializer`](connectors.md#desflow.connectors.egress.kafka.GlueAvroSerializer) | [Connector Classes](connectors.md) |
| [`GlueJsonSchemaDeserializer`](connectors.md#desflow.connectors.ingress.kafka.GlueJsonSchemaDeserializer) | [Connector Classes](connectors.md) |
| [`GlueJsonSchemaSerializer`](connectors.md#desflow.connectors.egress.kafka.GlueJsonSchemaSerializer) | [Connector Classes](connectors.md) |
| [`GlueProtobufDeserializer`](connectors.md#desflow.connectors.ingress.kafka.GlueProtobufDeserializer) | [Connector Classes](connectors.md) |
| [`GlueProtobufSerializer`](connectors.md#desflow.connectors.egress.kafka.GlueProtobufSerializer) | [Connector Classes](connectors.md) |
| [`Graph`](explain.md#desflow.explain.Graph) | [Explain Functions](explain.md) |
| [`Group`](settings.md#desflow.Group) | [Setting Classes](settings.md) |
| [`Hint`](explain.md#desflow.explain.Hint) | [Explain Functions](explain.md) |
| [`HistogramBin`](values.md#desflow.values.HistogramBin) | [Generated Values](values.md) |
| [`HolderResult`](explain.md#desflow.explain.HolderResult) | [Explain Functions](explain.md) |
| [`HttpEgress`](connectors.md#desflow.connectors.egress.http.HttpEgress) | [Connector Classes](connectors.md) |
| [`IcebergStorageEgress`](connectors.md#desflow.connectors.egress.iceberg.IcebergStorageEgress) | [Connector Classes](connectors.md) |
| [`IncidentConfig`](environment.md#desflow.IncidentConfig) | [Environment](environment.md) |
| [`InMemoryEgress`](connectors.md#desflow.connectors.egress.memory.InMemoryEgress) | [Connector Classes](connectors.md) |
| [`Interrupt`](settings.md#desflow.Interrupt) | [Setting Classes](settings.md) |
| [`Interval`](explain.md#desflow.explain.Interval) | [Explain Functions](explain.md) |
| [`Interval`](studies.md#desflow.analysis.Interval) | [Study Functions](studies.md) |
| [`interval`](studies.md#desflow.analysis.interval) | [Study Functions](studies.md) |
| [`IntervalLoad`](explain.md#desflow.explain.IntervalLoad) | [Explain Functions](explain.md) |
| [`JsonDeserializer`](connectors.md#desflow.connectors.ingress.kafka.JsonDeserializer) | [Connector Classes](connectors.md) |
| [`JsonlStorageEgress`](connectors.md#desflow.connectors.egress.storage.JsonlStorageEgress) | [Connector Classes](connectors.md) |
| [`JsonSerializer`](connectors.md#desflow.connectors.egress.kafka.JsonSerializer) | [Connector Classes](connectors.md) |
| [`KafkaAdminConnector`](connectors.md#desflow.connectors.admin.kafka.KafkaAdminConnector) | [Connector Classes](connectors.md) |
| [`KafkaDecisions`](connectors.md#desflow.connectors.decisions.kafka.KafkaDecisions) | [Connector Classes](connectors.md) |
| [`KafkaEgress`](connectors.md#desflow.connectors.egress.kafka.KafkaEgress) | [Connector Classes](connectors.md) |
| [`KafkaIngress`](connectors.md#desflow.connectors.ingress.kafka.KafkaIngress) | [Connector Classes](connectors.md) |
| [`LabelPayload`](environment.md#desflow.LabelPayload) | [Environment](environment.md) |
| [`Listen`](settings.md#desflow.Listen) | [Setting Classes](settings.md) |
| [`load_context`](model.md#desflow.load_context) | [Model Classes](model.md) |
| [`load_experiment`](studies.md#desflow.analysis.load_experiment) | [Study Functions](studies.md) |
| [`LocalIngress`](connectors.md#desflow.connectors.ingress.local.LocalIngress) | [Connector Classes](connectors.md) |
| [`Lookup`](values.md#desflow.values.Lookup) | [Generated Values](values.md) |
| [`LowLevelModel`](studies.md#desflow.LowLevelModel) | [Study Functions](studies.md) |
| [`Member`](settings.md#desflow.Member) | [Setting Classes](settings.md) |
| [`MessageDeserializer`](connectors.md#desflow.connectors.ingress.kafka.MessageDeserializer) | [Connector Classes](connectors.md) |
| [`MessageSerializer`](connectors.md#desflow.connectors.egress.kafka.MessageSerializer) | [Connector Classes](connectors.md) |
| [`ModelCheck`](model.md#desflow.blueprint.ModelCheck) | [Model Classes](model.md) |
| [`Next`](settings.md#desflow.Next) | [Setting Classes](settings.md) |
| [`NO_RECORD`](model.md#desflow.NO_RECORD) | [Model Classes](model.md) |
| [`Node`](explain.md#desflow.explain.Node) | [Explain Functions](explain.md) |
| [`NullField`](connectors.md#desflow.NullField) | [Connector Classes](connectors.md) |
| [`Observed`](studies.md#desflow.Observed) | [Study Functions](studies.md) |
| [`On`](settings.md#desflow.On) | [Setting Classes](settings.md) |
| [`OtlpEgress`](connectors.md#desflow.connectors.egress.otlp.OtlpEgress) | [Connector Classes](connectors.md) |
| [`ParamChange`](environment.md#desflow.ParamChange) | [Environment](environment.md) |
| [`ParamRejected`](environment.md#desflow.ParamRejected) | [Environment](environment.md) |
| [`ParquetStorageEgress`](connectors.md#desflow.connectors.egress.storage.ParquetStorageEgress) | [Connector Classes](connectors.md) |
| [`part`](settings.md#desflow.part) | [Setting Classes](settings.md) |
| [`PostgresEgress`](connectors.md#desflow.connectors.egress.postgres.PostgresEgress) | [Connector Classes](connectors.md) |
| [`PostgresIngress`](connectors.md#desflow.connectors.ingress.postgres.PostgresIngress) | [Connector Classes](connectors.md) |
| [`Precision`](studies.md#desflow.Precision) | [Study Functions](studies.md) |
| [`PreemptRule`](resources.md#desflow.resources.PreemptRule) | [Resource Classes](resources.md) |
| [`PreemptRule`](settings.md#desflow.PreemptRule) | [Setting Classes](settings.md) |
| [`Preview`](model.md#desflow.blueprint.Preview) | [Model Classes](model.md) |
| [`preview_builder`](model.md#desflow.blueprint.preview_builder) | [Model Classes](model.md) |
| [`Previous`](values.md#desflow.values.Previous) | [Generated Values](values.md) |
| [`PythonDecisions`](connectors.md#desflow.connectors.decisions.python.PythonDecisions) | [Connector Classes](connectors.md) |
| [`QueueFull`](resources.md#desflow.resources.QueueFull) | [Resource Classes](resources.md) |
| [`QueueOrder`](settings.md#desflow.QueueOrder) | [Setting Classes](settings.md) |
| [`Range`](studies.md#desflow.Range) | [Study Functions](studies.md) |
| [`read_column`](studies.md#desflow.analysis.read_column) | [Study Functions](studies.md) |
| [`read_trace`](environment.md#desflow.read_trace) | [Environment](environment.md) |
| [`RedisEgress`](connectors.md#desflow.connectors.egress.redis.RedisEgress) | [Connector Classes](connectors.md) |
| [`RedisIngress`](connectors.md#desflow.connectors.ingress.redis.RedisIngress) | [Connector Classes](connectors.md) |
| [`Release`](settings.md#desflow.Release) | [Setting Classes](settings.md) |
| [`render_terminal`](explain.md#desflow.explain.render_terminal) | [Explain Functions](explain.md) |
| [`Repeat`](connectors.md#desflow.Repeat) | [Connector Classes](connectors.md) |
| [`replay_rows`](environment.md#desflow.replay_rows) | [Environment](environment.md) |
| [`replicate`](studies.md#desflow.replicate) | [Study Functions](studies.md) |
| [`Replications`](studies.md#desflow.Replications) | [Study Functions](studies.md) |
| [`Request`](settings.md#desflow.Request) | [Setting Classes](settings.md) |
| [`ResourceBase`](resources.md#desflow.ResourceBase) | [Resource Classes](resources.md) |
| [`ResourceResult`](explain.md#desflow.explain.ResourceResult) | [Explain Functions](explain.md) |
| [`ResourceUnit`](resources.md#desflow.resources.ResourceUnit) | [Resource Classes](resources.md) |
| [`Resume`](settings.md#desflow.Resume) | [Setting Classes](settings.md) |
| [`Router`](model.md#desflow.Router) | [Model Classes](model.md) |
| [`Row`](environment.md#desflow.Row) | [Environment](environment.md) |
| [`Row`](values.md#desflow.values.Row) | [Generated Values](values.md) |
| [`Rule`](settings.md#desflow.Rule) | [Setting Classes](settings.md) |
| [`Run`](model.md#desflow.blueprint.Run) | [Model Classes](model.md) |
| [`run_breakdowns`](environment.md#desflow.run_breakdowns) | [Environment](environment.md) |
| [`run_experiment`](studies.md#desflow.run_experiment) | [Study Functions](studies.md) |
| [`run_incident`](environment.md#desflow.run_incident) | [Environment](environment.md) |
| [`run_scenario`](environment.md#desflow.run_scenario) | [Environment](environment.md) |
| [`RunLoad`](explain.md#desflow.explain.RunLoad) | [Explain Functions](explain.md) |
| [`Running`](settings.md#desflow.Running) | [Setting Classes](settings.md) |
| [`RunResult`](studies.md#desflow.analysis.RunResult) | [Study Functions](studies.md) |
| [`RunSegment`](model.md#desflow.blueprint.RunSegment) | [Model Classes](model.md) |
| [`Sampler`](environment.md#desflow.Sampler) | [Environment](environment.md) |
| [`SchemaRegistryError`](connectors.md#desflow.connectors.egress.kafka.SchemaRegistryError) | [Connector Classes](connectors.md) |
| [`Scope`](model.md#desflow.Scope) | [Model Classes](model.md) |
| [`Search`](studies.md#desflow.Search) | [Study Functions](studies.md) |
| [`SearchResult`](studies.md#desflow.analysis.SearchResult) | [Study Functions](studies.md) |
| [`SecretInfo`](server.md#desflow.server.SecretInfo) | [Server Classes](server.md) |
| [`SecretRequest`](server.md#desflow.server.SecretRequest) | [Server Classes](server.md) |
| [`SecretStore`](server.md#desflow.server.SecretStore) | [Server Classes](server.md) |
| [`Segment`](settings.md#desflow.Segment) | [Setting Classes](settings.md) |
| [`SegmentEvery`](model.md#desflow.blueprint.SegmentEvery) | [Model Classes](model.md) |
| [`SerializationError`](connectors.md#desflow.connectors.egress.kafka.SerializationError) | [Connector Classes](connectors.md) |
| [`ShiftTime`](connectors.md#desflow.ShiftTime) | [Connector Classes](connectors.md) |
| [`Signal`](model.md#desflow.Signal) | [Model Classes](model.md) |
| [`SignalFailed`](model.md#desflow.SignalFailed) | [Model Classes](model.md) |
| [`SimParameter`](environment.md#desflow.SimParameter) | [Environment](environment.md) |
| [`SimulationContext`](model.md#desflow.SimulationContext) | [Model Classes](model.md) |
| [`SimulationRegistry`](environment.md#desflow.SimulationRegistry) | [Environment](environment.md) |
| [`SinkFaults`](connectors.md#desflow.SinkFaults) | [Connector Classes](connectors.md) |
| [`SourceMap`](studies.md#desflow.analysis.SourceMap) | [Study Functions](studies.md) |
| [`Spawn`](settings.md#desflow.Spawn) | [Setting Classes](settings.md) |
| [`Split`](settings.md#desflow.Split) | [Setting Classes](settings.md) |
| [`StartEntity`](settings.md#desflow.StartEntity) | [Setting Classes](settings.md) |
| [`StartPlace`](settings.md#desflow.StartPlace) | [Setting Classes](settings.md) |
| [`Step`](settings.md#desflow.Step) | [Setting Classes](settings.md) |
| [`Stop`](settings.md#desflow.Stop) | [Setting Classes](settings.md) |
| [`StoreBase`](resources.md#desflow.StoreBase) | [Resource Classes](resources.md) |
| [`t_quantile`](studies.md#desflow.analysis.t_quantile) | [Study Functions](studies.md) |
| [`TaskFailed`](model.md#desflow.TaskFailed) | [Model Classes](model.md) |
| [`TaskResult`](explain.md#desflow.explain.TaskResult) | [Explain Functions](explain.md) |
| [`TelemetryPayload`](environment.md#desflow.TelemetryPayload) | [Environment](environment.md) |
| [`Template`](values.md#desflow.values.Template) | [Generated Values](values.md) |
| [`time_to_seconds`](environment.md#desflow.time_to_seconds) | [Environment](environment.md) |
| [`to_json`](explain.md#desflow.explain.to_json) | [Explain Functions](explain.md) |
| [`Transfer`](model.md#desflow.Transfer) | [Model Classes](model.md) |
| [`Unit`](environment.md#desflow.Unit) | [Environment](environment.md) |
| [`UnitResource`](resources.md#desflow.UnitResource) | [Resource Classes](resources.md) |
| [`Upstream`](model.md#desflow.Upstream) | [Model Classes](model.md) |
| [`ValueGenerationError`](values.md#desflow.values.ValueGenerationError) | [Generated Values](values.md) |
| [`ValueRuntime`](values.md#desflow.values.ValueRuntime) | [Generated Values](values.md) |
| [`Verification`](explain.md#desflow.explain.Verification) | [Explain Functions](explain.md) |
| [`verify`](explain.md#desflow.explain.verify.verify) | [Explain Functions](explain.md) |
| [`Wait`](settings.md#desflow.Wait) | [Setting Classes](settings.md) |
| [`Warmup`](studies.md#desflow.analysis.Warmup) | [Study Functions](studies.md) |
