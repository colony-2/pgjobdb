package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"

	"github.com/colony-2/jobdb/pkg/jobdb/cli"
	remoteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	pgjobdbruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/spf13/cobra"

	_ "github.com/colony-2/jobdb/pkg/jobdb/blobstore/gocdk"
)

const (
	postgresDSNEnvVar      = "JOBDB_POSTGRES_DSN"
	sqliteDSNEnvVar        = "JOBDB_SQLITE_DSN"
	listenAddrEnvVar       = "JOBDB_LISTEN"
	defaultSetupTimeout    = 45 * time.Second
	defaultShutdownTimeout = 10 * time.Second
)

type directServerConfig struct {
	ListenAddr             string
	PostgresDSN            string
	BlobStoreURI           string
	MaxInlineArtifactBytes int64
	LeaseTokenSigningKey   []byte
}

var runDirectServerFunc = runDirectServer

func newRootCmd() *cobra.Command {
	root := cli.NewRootCmd()
	// Remove the inherited mutation, including its executable registration.
	for _, goals := range root.Commands() {
		if goals.Name() != "goals" {
			continue
		}
		for _, child := range goals.Commands() {
			if child.Name() == "add-candidate" {
				goals.RemoveCommand(child)
			}
		}
		goals.Short = "Inspect goals and record explicit failure"
		goals.Long = ""
		goals.Args = cobra.NoArgs
		goals.RunE = func(cmd *cobra.Command, _ []string) error { return cmd.Help() }
	}
	for _, command := range root.Commands() {
		if command.Name() == "project" {
			command.AddCommand(newPostgresProjectsCmd())
		}
	}
	root.AddCommand(newDirectCmd(), newServeCmd())
	return root
}

func newDirectCmd() *cobra.Command {
	var postgresDSN string
	cmd := &cobra.Command{
		Use:   "direct",
		Short: "Run a direct runtime with Postgres-backed records",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			dsn, err := resolveRequiredString(postgresDSN, postgresDSNEnvVar, "postgres DSN")
			if err != nil {
				return err
			}
			listenAddr, err := cmd.Root().PersistentFlags().GetString("listen")
			if err != nil {
				return err
			}
			blobStoreURI, err := cmd.Root().PersistentFlags().GetString("blob-store-uri")
			if err != nil {
				return err
			}
			return runDirectServerFunc(cmd.Context(), directServerConfig{
				ListenAddr:   listenAddr,
				PostgresDSN:  dsn,
				BlobStoreURI: blobStoreURI,
			})
		},
	}
	cmd.AddCommand(newMigrationCmd(false), newMigrationCmd(true))
	cmd.Flags().StringVar(&postgresDSN, "postgres-dsn", "", "postgres DSN for pgjobdb state (overrides "+postgresDSNEnvVar+")")
	return cmd
}

func runDirectServer(ctx context.Context, cfg directServerConfig) error {
	setupCtx, cancel := context.WithTimeout(ctx, defaultSetupTimeout)
	defer cancel()
	runtime, err := pgjobdbruntime.OpenDSN(setupCtx, cfg.PostgresDSN, pgjobdbruntime.Config{
		BlobStoreURI:           cfg.BlobStoreURI,
		MaxInlineArtifactBytes: cfg.MaxInlineArtifactBytes,
	})
	if err != nil {
		return fmt.Errorf("build direct runtime: %w", err)
	}

	var handler http.Handler
	if len(cfg.LeaseTokenSigningKey) == 0 {
		handler = remoteruntime.NewConsumerServer(runtime)
	} else {
		handler, err = remoteruntime.NewConsumerServerWithOptions(runtime, remoteruntime.ServerOptions{
			LeaseTokenSigningKey: cfg.LeaseTokenSigningKey,
		})
		if err != nil {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
			defer cleanupCancel()
			return errors.Join(fmt.Errorf("build remote server: %w", err), runtime.Close(cleanupCtx))
		}
	}

	log.Printf("using direct Postgres runtime")
	return cli.ServeHTTP(ctx, cfg.ListenAddr, administrativeCellIngress(handler), runtime.Close)
}

func resolveRequiredString(flagValue, envVar, fieldName string) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}
	if envValue := os.Getenv(envVar); envValue != "" {
		return envValue, nil
	}
	return "", fmt.Errorf("%s is required via --postgres-dsn or %s", fieldName, envVar)
}

// The standalone server retains its administrative ingress model. Deployments
// must authenticate access upstream; embeddings install their own verified policy.
func administrativeCellIngress(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := jobdb.WithCellAuthority(r.Context(), jobdb.CellAuthority{Principal: "server-administrator", TenantID: "*", Permissions: map[string]bool{"cells.create": true, "cells.get": true, "cells.list": true, "cells.update": true, "cells.retire": true, "cells.restore": true, "jobs.submit": true, "goals.get": true, "goals.select-primary": true, "jobs.list": true, "jobs.acquire": true}})
		ctx = jobdb.WithPrimaryGoalSelectionAuthorizer(ctx, func(ctx context.Context, goal jobdb.GoalKey, target jobdb.ResolvedCell) error {
			for _, permission := range []string{"goals.get", "goals.select-primary"} {
				if err := jobdb.AuthorizeCell(ctx, goal.TenantId, target.CellID, permission); err != nil {
					return jobdb.ErrPrimaryGoalSelectionForbidden
				}
			}
			return nil
		})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
