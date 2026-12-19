package kube

import (
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/softcane/managed-agent-orchestrator/internal/repository"
	"github.com/softcane/managed-agent-orchestrator/internal/task"
	"github.com/softcane/managed-agent-orchestrator/internal/workspaceio"
)

const (
	gitCredentialVolume    = "mao-git-credentials"
	workspaceInitContainer = "mao-workspace-init"
)

// configureWorkspaceInit adds the orchestrator-owned init container only after
// the source connector template has passed validation.
func configureWorkspaceInit(record task.Record, podSpec, connector map[string]any, workSecretName string) error {
	checkouts := record.Workflow.Repositories
	if len(checkouts) == 0 {
		return nil
	}
	if connector["name"] == workspaceInitContainer {
		return fmt.Errorf("%w: reserved Git workspace init container name", task.ErrInvalid)
	}
	metadata, err := json.Marshal(checkouts)
	if err != nil {
		return task.ErrInvalid
	}
	directory, _ := connector["workingDir"].(string)
	mounts, _, _ := unstructured.NestedSlice(connector, "volumeMounts")
	volumes, _, _ := unstructured.NestedSlice(podSpec, "volumes")
	if err := validateGitWorkspaceMounts(mounts, volumes, directory); err != nil {
		return err
	}
	credentialMount, credentialVolume, err := gitCredentialProjection(record, checkouts, workSecretName)
	if err != nil {
		return err
	}
	if credentialVolume != nil {
		volumes = append(volumes, credentialVolume)
		podSpec["volumes"] = volumes
		mounts = append(mounts, credentialMount)
	}
	connector["volumeMounts"] = mounts
	connectorEnv, _, _ := unstructured.NestedSlice(connector, "env")
	initEnv := []any{envValue(workspaceio.RepositoriesEnv, string(metadata))}
	for _, entry := range connectorEnv {
		variable, ok := entry.(map[string]any)
		if !ok {
			return task.ErrInvalid
		}
		if _, isLiteral := variable["value"]; isLiteral && variable["name"] == "GIT_SSL_CAINFO" {
			initEnv = append(initEnv, variable)
		}
	}
	connector["env"] = append(connectorEnv, initEnv[0])
	init := map[string]any{
		"name": workspaceInitContainer, "image": connector["image"],
		"command": []any{"/usr/local/bin/mao-workspace", "bootstrap"},
		"args":    []any{literalEnv(directory), strconv.FormatBool(record.Attempt > 1)},
		"env":     initEnv, "volumeMounts": mounts,
	}
	for _, key := range []string{"imagePullPolicy", "securityContext", "resources"} {
		if value, ok := connector[key]; ok {
			init[key] = value
		}
	}
	podSpec["initContainers"] = []any{init}
	return nil
}

func validateGitWorkspaceMounts(mounts, volumes []any, directory string) error {
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		if volume["name"] == gitCredentialVolume {
			return fmt.Errorf("%w: reserved Git credential volume", task.ErrInvalid)
		}
	}
	workspace := false
	for _, raw := range mounts {
		mount, _ := raw.(map[string]any)
		// Bootstrap shares mounts but has its own minimal environment.
		if expr, _ := mount["subPathExpr"].(string); expr != "" {
			return fmt.Errorf("%w: Git workspace init cannot expand subPathExpr", task.ErrInvalid)
		}
		name, _ := mount["name"].(string)
		mountPath, _ := mount["mountPath"].(string)
		cleaned := path.Clean(mountPath)
		credentialPath := workspaceio.CredentialsDirectory
		if cleaned == credentialPath || strings.HasPrefix(cleaned, credentialPath+"/") || strings.HasPrefix(credentialPath, cleaned+"/") || cleaned == "/" || name == gitCredentialVolume {
			return fmt.Errorf("%w: reserved Git credential mount", task.ErrInvalid)
		}
		if cleaned == directory || strings.HasPrefix(directory, cleaned+"/") {
			if mount["readOnly"] == true {
				return fmt.Errorf("%w: Git workspace mount must be writable", task.ErrInvalid)
			}
			workspace = true
		}
	}
	if !workspace {
		return fmt.Errorf("%w: repositories require a shared workspace volume mounted at %s or its parent", task.ErrInvalid, directory)
	}
	return nil
}

func gitCredentialProjection(record task.Record, checkouts map[string]task.RepositoryCheckout, workSecretName string) (map[string]any, map[string]any, error) {
	var sources []any
	for _, alias := range slices.Sorted(maps.Keys(checkouts)) {
		checkout := checkouts[alias]
		if !repository.ValidAlias(alias) {
			return nil, nil, task.ErrInvalid
		}
		ref := checkout.CredentialRef
		if ref == nil {
			continue
		}
		if !repository.ValidHTTPSURL(checkout.URL) || len(validation.IsDNS1123Subdomain(ref.Name)) != 0 ||
			len(validation.IsConfigMapKey(ref.Key)) != 0 || ref.Name == record.Workflow.Binding.CredentialRef.Name ||
			ref.Name == record.WorkSecretName || ref.Name == workSecretName {
			return nil, nil, fmt.Errorf("%w: Git credential reference", task.ErrInvalid)
		}
		source := map[string]any{"name": ref.Name, "items": []any{map[string]any{"key": ref.Key, "path": alias}}}
		sources = append(sources, map[string]any{"secret": source})
	}
	if len(sources) == 0 {
		return nil, nil, nil
	}
	mount := map[string]any{"name": gitCredentialVolume, "mountPath": workspaceio.CredentialsDirectory, "readOnly": true}
	volume := map[string]any{"name": gitCredentialVolume, "projected": map[string]any{"defaultMode": int64(0444), "sources": sources}}
	return mount, volume, nil
}
