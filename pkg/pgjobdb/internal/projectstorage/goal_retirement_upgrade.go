package projectstorage

import (
	"context"
	"fmt"
)

type GoalRetirementSource struct {
	receipt, schedulerCertificate, cellCertificate, structure string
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
