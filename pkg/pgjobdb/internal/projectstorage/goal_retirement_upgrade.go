package projectstorage

import (
	"context"
	"database/sql"
	"fmt"
)

type GoalRetirementSource struct {
	receipt, schedulerCertificate, cellCertificate, structure string
}

func ReadGoalRetirementSource(ctx context.Context, tx *sql.Tx) (*GoalRetirementSource, error) {
	var present bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.project_installation') IS NOT NULL`).Scan(&present); err != nil || !present {
		return nil, err
	}
	if err := Verify(ctx, tx); err != nil {
		return nil, err
	}
	_, payload, err := readReceipt(ctx, tx)
	if err != nil {
		return nil, err
	}
	source, err := recordedRetirementInputs(ctx, tx, payload)
	if err != nil {
		return nil, err
	}
	source.structure, err = structure(ctx, tx, cellConfigurationFormat)
	return &source, err
}

func recordedRetirementInputs(ctx context.Context, q Queryer, payload []byte) (GoalRetirementSource, error) {
	source := GoalRetirementSource{receipt: Digest(payload)}
	for table, digest := range map[string]*string{
		"project_scheduler_upgrade":          &source.schedulerCertificate,
		"project_cell_configuration_upgrade": &source.cellCertificate,
	} {
		var exists bool
		if err := q.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, "pgjobdb."+table).Scan(&exists); err != nil {
			return source, err
		}
		if exists {
			var raw []byte
			if err := q.QueryRowContext(ctx, `SELECT row_to_json(c) FROM pgjobdb.`+table+` c WHERE singleton=1`).Scan(&raw); err != nil {
				return source, err
			}
			*digest = Digest(raw)
		}
	}
	return source, nil
}

func (source GoalRetirementSource) binding(target string) string {
	return Digest([]byte(fmt.Sprintf("project-goal-retirement/v1\n17\n18\n%s\n%s\n%s\n%s\n%s\n",
		source.receipt, source.schedulerCertificate, source.cellCertificate, source.structure, target)))
}

func (source GoalRetirementSource) Certify(ctx context.Context, tx *sql.Tx) error {
	if err := VerifyTargetGuards(ctx, tx, goalRetirementFormat); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE pgjobdb.project_goal_retirement_upgrade (
 singleton SMALLINT PRIMARY KEY CHECK(singleton=1),
 source_format INTEGER NOT NULL CHECK(source_format=17),
 target_format INTEGER NOT NULL CHECK(target_format=18),
 source_receipt TEXT NOT NULL, source_scheduler_certificate TEXT NOT NULL,
 source_cell_certificate TEXT NOT NULL, source_structure TEXT NOT NULL,
 target_structure TEXT NOT NULL, binding TEXT NOT NULL)`); err != nil {
		return err
	}
	target, err := structure(ctx, tx, goalRetirementFormat)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO pgjobdb.project_goal_retirement_upgrade VALUES(1,17,18,$1,$2,$3,$4,$5,$6)`,
		source.receipt, source.schedulerCertificate, source.cellCertificate, source.structure, target, source.binding(target))
	return err
}

func verifyGoalRetirementBinding(ctx context.Context, q Queryer, receipt Receipt, payload []byte) error {
	source, err := recordedRetirementInputs(ctx, q, payload)
	if err != nil {
		return err
	}
	var present bool
	if err := q.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.project_goal_retirement_upgrade') IS NOT NULL`).Scan(&present); err != nil {
		return err
	}
	if !present && receipt.SchedulerFormat == goalRetirementFormat && source.schedulerCertificate == "" && source.cellCertificate == "" {
		return verifyStructure(ctx, q, goalRetirementFormat, receipt.Structure)
	}
	if !present {
		return fmt.Errorf("missing project goal retirement certification")
	}
	var observed GoalRetirementSource
	var target, binding string
	var sourceFormat, targetFormat int
	err = q.QueryRowContext(ctx, `SELECT source_format,target_format,source_receipt,source_scheduler_certificate,
 source_cell_certificate,source_structure,target_structure,binding
 FROM pgjobdb.project_goal_retirement_upgrade WHERE singleton=1`).Scan(&sourceFormat, &targetFormat, &observed.receipt,
		&observed.schedulerCertificate, &observed.cellCertificate, &observed.structure, &target, &binding)
	if err != nil {
		return err
	}
	source.structure = observed.structure
	if source != observed || sourceFormat != cellConfigurationFormat || targetFormat != goalRetirementFormat || binding != source.binding(target) {
		return fmt.Errorf("invalid project goal retirement certification")
	}
	return verifyStructure(ctx, q, goalRetirementFormat, target)
}
