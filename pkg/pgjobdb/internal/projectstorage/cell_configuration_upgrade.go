package projectstorage

import (
	"context"
	"database/sql"
	"fmt"
)

const (
	cellConfigurationFormat = 17
	goalRetirementFormat    = 18
	cellConfigurationTable  = "pgjobdb.cell_configuration"
)

type CellConfigurationUpgrade struct {
	receipt, structure, priorCertificate string
}

func readCellUpgradeSource(ctx context.Context, q Queryer, receipt Receipt, payload []byte, certified bool, priorStructure sql.NullString) (CellConfigurationUpgrade, error) {
	var source CellConfigurationUpgrade
	var err error
	source.receipt = Digest(payload)
	source.structure, err = expectedSchedulerStructure(ctx, q, receipt, payload, leaseActivityFormat, certified, priorStructure)
	if err != nil {
		return source, err
	}
	if certified {
		var prior []byte
		if err := q.QueryRowContext(ctx, `SELECT row_to_json(c) FROM pgjobdb.project_scheduler_upgrade c WHERE singleton=1`).Scan(&prior); err != nil {
			return source, err
		}
		source.priorCertificate = Digest(prior)
	}
	return source, nil
}

func (source CellConfigurationUpgrade) binding(target string) string {
	return Digest([]byte(fmt.Sprintf("project-cell-configuration/v1\n%d\n%d\n%s\n%s\n%s\n%s\n",
		leaseActivityFormat, cellConfigurationFormat, source.receipt, source.structure, source.priorCertificate, target)))
}

func verifyCellConfigurationBinding(ctx context.Context, q Queryer, receipt Receipt, payload []byte, certified, cellCertified bool, priorStructure sql.NullString) error {
	if receipt.SchedulerFormat == cellConfigurationFormat && !certified && !cellCertified && !priorStructure.Valid {
		return verifyStructure(ctx, q, cellConfigurationFormat, receipt.Structure)
	}
	if !cellCertified {
		return fmt.Errorf("missing project cell configuration upgrade certification")
	}
	source, err := readCellUpgradeSource(ctx, q, receipt, payload, certified, priorStructure)
	if err != nil {
		return err
	}
	var recorded CellConfigurationUpgrade
	var sourceFormat, targetFormat int
	var target, binding string
	err = q.QueryRowContext(ctx, `SELECT source_format,target_format,source_receipt_sha256,source_structure_sha256,source_certificate_sha256,target_structure_sha256,binding_sha256
 FROM pgjobdb.project_cell_configuration_upgrade WHERE singleton=1`).Scan(&sourceFormat, &targetFormat, &recorded.receipt, &recorded.structure, &recorded.priorCertificate, &target, &binding)
	if err != nil || sourceFormat != leaseActivityFormat || targetFormat != cellConfigurationFormat || recorded != source || binding != source.binding(target) {
		return fmt.Errorf("invalid project cell configuration upgrade certification")
	}
	return verifyStructure(ctx, q, cellConfigurationFormat, target)
}
