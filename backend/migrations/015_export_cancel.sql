-- 导出任务取消：状态机新增 CANCELED（《05》§1.10）

ALTER TABLE export_task DROP CONSTRAINT IF EXISTS export_task_status_check;
ALTER TABLE export_task ADD CONSTRAINT export_task_status_check
  CHECK (status IN ('PENDING','RUNNING','COMPLETED','FAILED','CANCELED'));
