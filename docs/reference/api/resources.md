# Resource Classes

Resources, containers and stores, with their requests. [Python API](index.md) lists every name.

<!-- prettier-ignore -->
::: desflow.ResourceBase
    options:
      heading_level: 2
      members:
        - request
        - release
        - in_use
        - count
        - capacity

<!-- prettier-ignore -->
::: desflow.DynamicResource
    options:
      heading_level: 2
      members: false

<!-- prettier-ignore -->
::: desflow.UnitResource
    options:
      heading_level: 2
      members: false

<!-- prettier-ignore -->
::: desflow.ContainerBase
    options:
      heading_level: 2
      members:
        - put
        - get

<!-- prettier-ignore -->
::: desflow.DynamicContainer
    options:
      heading_level: 2
      members:
        - put
        - get
        - level
        - capacity
        - putters_waiting
        - getters_waiting

<!-- prettier-ignore -->
::: desflow.StoreBase
    options:
      heading_level: 2
      members:
        - put
        - get

<!-- prettier-ignore -->
::: desflow.DynamicStore
    options:
      heading_level: 2
      members:
        - put
        - get
        - items
        - capacity
        - putters_waiting
        - getters_waiting

<!-- prettier-ignore -->
::: desflow.resources.DynamicResourceRequest
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.DynamicRelease
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.ResourceUnit
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.PreemptRule
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.QueueFull
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.DynamicContainerPut
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.DynamicContainerGet
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.DynamicStorePut
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.DynamicStoreGet
    options:
      heading_level: 2

<!-- prettier-ignore -->
::: desflow.resources.DynamicFilterStoreGet
    options:
      heading_level: 2
