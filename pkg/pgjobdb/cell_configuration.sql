CREATE TABLE pgjobdb.cell_configuration (
 tenant_id TEXT NOT NULL,
 cell_id TEXT NOT NULL,
 snapshot BYTEA NOT NULL,
 PRIMARY KEY (tenant_id,cell_id),
 FOREIGN KEY (tenant_id,cell_id) REFERENCES pgjobdb.cells(tenant_id,cell_id)
);
