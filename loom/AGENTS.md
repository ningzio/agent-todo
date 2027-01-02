# Loom agent instructions

表/模块只为已跑通真实机制建，预留表与未启用功能先行物化一律不建，DDL 变更必须经独立评审。

For every changed SQL migration file, put this review marker on the first line:

```sql
-- DDL-Review: task=T-123 reviewed-by=@handle
```

Use the task ID and the independent reviewer's handle. Run `./scripts/check-ddl-review.py origin/loom` from the repository. The check compares changed migrations and newly introduced table names with the selected base. Existing unchanged migration files do not need a marker. Each new table must be referenced by changed non-test Go source in the same change.
