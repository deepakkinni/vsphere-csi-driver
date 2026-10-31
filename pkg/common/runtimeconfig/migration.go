/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package runtimeconfig

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/gcfg.v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/vsphere-csi-driver/v3/pkg/common/config"
)

const (
	// FileVolumeSourceAnnotation identifies the API writer during package adoption.
	FileVolumeSourceAnnotation = "csi.vsphere.vmware.com/file-volume-config-source"
	// FileVolumeSourceMigrating freezes legacy API writes until the package installs runtime configuration.
	FileVolumeSourceMigrating = "migrating"
	// FileVolumeSourceRuntime selects the runtime ConfigMap permanently.
	FileVolumeSourceRuntime = "runtime"

	csiConfigSecretName         = "vsphere-config-secret"
	csiConfigSecretKey          = "vsphere-cloud-provider.conf"
	fileVolumeInitializedSuffix = ".initialized"
	fileVolumeMigrationMapName  = "vsphere-csi-file-volume-migration"
	fileVolumeMigrationOrigin   = "csi.vsphere.vmware.com/file-volume-migration-origin"
	fileVolumeMigrationVCDB     = "legacy-vcdb"
)

// FileVolumeMigrationOptions supplies defaults only for a new Supervisor without an existing CSI Secret.
type FileVolumeMigrationOptions struct {
	Namespace      string
	SDDCName       string
	Activated      bool
	TargetClusters string
}

type fileVolumeMigrationSettings struct {
	activated bool
	clusters  string
}

// MigrateFileVolumeConfig transfers legacy intent before kapp replaces the CSI Secret.
// The package creates the empty ConfigMap first and publishes runtime ownership after this succeeds.
func MigrateFileVolumeConfig(ctx context.Context, client kubernetes.Interface, opts FileVolumeMigrationOptions) error {
	if len(validation.IsDNS1123Label(opts.Namespace)) > 0 || len(validation.IsDNS1123Subdomain(opts.SDDCName)) > 0 {
		return fmt.Errorf("file-volume migration requires valid namespace and SDDC names")
	}
	_, err := client.CoreV1().ConfigMaps(opts.Namespace).Get(ctx, FileVolumeConfigMapName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get runtime file-volume ConfigMap: %w", err)
	}
	secret, runtimeSource, err := freezeFileVolumeSource(ctx, client, opts.Namespace)
	if err != nil {
		return err
	}
	settings := fileVolumeMigrationSettings{activated: opts.Activated, clusters: opts.TargetClusters}
	if secret != nil && !runtimeSource {
		settings, _, err = parseFileVolumeSource(secret)
		if err != nil {
			return err
		}
		settings, err = selectFileVolumeMigrationSeed(ctx, client, opts.Namespace, settings)
		if err != nil {
			return err
		}
	}
	return initializeFileVolumeMigration(ctx, client, opts, settings, secret != nil && !runtimeSource, runtimeSource)
}

func selectFileVolumeMigrationSeed(ctx context.Context, client kubernetes.Interface, namespace string,
	legacy fileVolumeMigrationSettings) (fileVolumeMigrationSettings, error) {
	seed, err := client.CoreV1().ConfigMaps(namespace).Get(ctx, fileVolumeMigrationMapName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return legacy, nil
	}
	if err != nil {
		return fileVolumeMigrationSettings{}, fmt.Errorf("get file-volume migration seed: %w", err)
	}
	if seed.Annotations[fileVolumeMigrationOrigin] != fileVolumeMigrationVCDB {
		return legacy, nil
	}
	// Legacy INI generation could gate activation on targets; the VCDB seed preserves the administrator's intent.
	return migrationConfigMapSettings(seed, "fileVolumeActivated", "targetvSANFileShareClusters")
}

func freezeFileVolumeSource(ctx context.Context, client kubernetes.Interface,
	namespace string) (*corev1.Secret, bool, error) {
	var frozen *corev1.Secret
	var runtimeSource bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		secret, err := client.CoreV1().Secrets(namespace).Get(ctx, csiConfigSecretName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			frozen = nil
			runtimeSource = false
			return nil
		}
		if err != nil {
			return fmt.Errorf("get CSI configuration Secret: %w", err)
		}
		source := secret.Annotations[FileVolumeSourceAnnotation]
		if source == FileVolumeSourceRuntime {
			frozen, runtimeSource = secret, true
			return nil
		}
		if source != "" && source != FileVolumeSourceMigrating {
			return fmt.Errorf("unrecognized CSI file-volume configuration source %q", source)
		}
		_, usesRuntime, err := parseFileVolumeSource(secret)
		if err != nil {
			return err
		}
		if usesRuntime && source == FileVolumeSourceMigrating {
			return fmt.Errorf("migrating CSI file-volume source conflicts with service-account configuration")
		}
		if usesRuntime || source == FileVolumeSourceMigrating {
			frozen, runtimeSource = secret, usesRuntime
			return nil
		}
		if secret.Annotations == nil {
			secret.Annotations = make(map[string]string)
		}
		secret.Annotations[FileVolumeSourceAnnotation] = FileVolumeSourceMigrating
		frozen, err = client.CoreV1().Secrets(namespace).Update(ctx, secret, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		return nil, false, fmt.Errorf("freeze legacy file-volume configuration: %w", err)
	}
	return frozen, runtimeSource, nil
}

func parseFileVolumeSource(secret *corev1.Secret) (fileVolumeMigrationSettings, bool, error) {
	raw, exists := secret.Data[csiConfigSecretKey]
	if !exists || len(raw) == 0 {
		return fileVolumeMigrationSettings{}, false, fmt.Errorf("CSI configuration Secret has no configuration document")
	}
	cfg := &config.Config{}
	if err := gcfg.FatalOnly(gcfg.ReadInto(cfg, strings.NewReader(string(raw)))); err != nil {
		// Parser errors can contain configuration values, including credentials.
		return fileVolumeMigrationSettings{}, false, fmt.Errorf("CSI configuration document cannot be parsed")
	}
	if cfg.Global.VSphereServiceAccount != "" {
		return fileVolumeMigrationSettings{}, true, nil
	}
	if len(cfg.VirtualCenterRaw) != 1 {
		return fileVolumeMigrationSettings{}, false, fmt.Errorf("legacy CSI configuration must contain one vCenter")
	}
	for _, vc := range cfg.VirtualCenterRaw {
		return fileVolumeMigrationSettings{
			activated: vc.FileVolumeActivated,
			clusters:  vc.TargetvSANFileShareClusters,
		}, false, nil
	}
	return fileVolumeMigrationSettings{}, false, fmt.Errorf("legacy CSI configuration has no vCenter")
}

func initializeFileVolumeMigration(ctx context.Context, client kubernetes.Interface, opts FileVolumeMigrationOptions,
	settings fileVolumeMigrationSettings, legacySource, runtimeSource bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm, err := client.CoreV1().ConfigMaps(opts.Namespace).Get(ctx, FileVolumeConfigMapName, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get runtime file-volume ConfigMap: %w", err)
		}
		activationKey := opts.SDDCName + fileVolumeActivatedSuffix
		clustersKey := opts.SDDCName + targetvSANFileShareClustersSufx
		initializedKey := opts.SDDCName + fileVolumeInitializedSuffix
		initialized := cm.Data[initializedKey] == "true"
		_, hasActivation := cm.Data[activationKey]
		_, hasClusters := cm.Data[clustersKey]
		_, hasInitialized := cm.Data[initializedKey]
		if runtimeSource || hasActivation || hasClusters || hasInitialized {
			current, err := migrationConfigMapSettings(cm, activationKey, clustersKey)
			if err != nil {
				return err
			}
			if legacySource && !sameFileVolumeSettings(current, settings) {
				return fmt.Errorf("runtime file-volume configuration differs from frozen legacy settings")
			}
			if initialized {
				return nil
			}
		} else {
			if cm.Data == nil {
				cm.Data = make(map[string]string)
			}
			cm.Data[activationKey] = strconv.FormatBool(settings.activated)
			cm.Data[clustersKey] = settings.clusters
		}
		cm.Data[initializedKey] = "true"
		_, err = client.CoreV1().ConfigMaps(opts.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
		return err
	})
}

func migrationConfigMapSettings(cm *corev1.ConfigMap,
	activationKey, clustersKey string) (fileVolumeMigrationSettings, error) {
	value, exists := cm.Data[activationKey]
	if !exists {
		return fileVolumeMigrationSettings{}, fmt.Errorf("runtime file-volume configuration lacks activation for its SDDC")
	}
	activated, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		return fileVolumeMigrationSettings{}, fmt.Errorf("runtime file-volume activation is invalid")
	}
	return fileVolumeMigrationSettings{activated: activated, clusters: cm.Data[clustersKey]}, nil
}

func sameFileVolumeSettings(a, b fileVolumeMigrationSettings) bool {
	return a.activated == b.activated && slices.Equal(migrationClusters(a.clusters), migrationClusters(b.clusters))
}

func migrationClusters(value string) []string {
	var clusters []string
	for _, cluster := range strings.Split(value, ",") {
		if cluster = strings.TrimSpace(cluster); cluster != "" {
			clusters = append(clusters, cluster)
		}
	}
	slices.Sort(clusters)
	return slices.Compact(clusters)
}
