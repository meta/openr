---
name: openr-thrift-sync
description: Catch missing counterpart updates when adding Open/R Thrift fields.
metadata:
  oncalls: routing_protocol
  strict: true
  apply_to_path: '^fbcode/openr/.*\.thrift$'
---

# Open/R Thrift Field Additions

- When adding a field to an Open/R Thrift schema in either repository, MUST identify its existing counterpart in the other repository and add the corresponding field before completing the task. Check the new field's ID, name, type, default, and documentation; preserve intentional repository and version differences.
- For `fbcode/openr/if/OpenrConfig.thrift`, the counterpart is `configerator/source/openr/if/OpenrConfig.thrift`. For `fbcode/openr/if/OpenrConfigV2.thrift`, the counterpart is `configerator/source/openr/if/OpenrConfigV2.thrift`. Check only the changed version against its same-named counterpart; do not require V1 and V2 to be byte-for-byte identical.
- If a schema has no counterpart, do not create one or require unrelated schemas to change. For generated files, add the field to the canonical source and regenerate the corresponding output; NEVER hand-edit generated files.
- Run `conf build` for actual Configerator schema changes and the relevant fbcode Thrift checks. Record the new field's counterpart changes and checks in the test plan; report a required but unavailable counterpart checkout as unfinished work.
