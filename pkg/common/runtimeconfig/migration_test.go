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
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	migrationSDDCName      = "sddc-1"
	migrationActivationKey = migrationSDDCName + fileVolumeActivatedSuffix
	migrationTargetsKey    = migrationSDDCName + targetvSANFileShareClustersSufx
	migrationInitKey       = migrationSDDCName + fileVolumeInitializedSuffix
	migrationLegacyConfig  = "[VirtualCenter \"vc.example.com\"]\nuser = \"test\"\npassword = \"credential-sentinel\"\n"
	migrationRuntimeConfig = "[Global]\nvsphere-service-account = \"csi\"\n" +
		"[VirtualCenter \"vc.example.com\"]\nsddc-name = \"sddc-1\"\n"
)

func migrationOptions() FileVolumeMigrationOptions {
	return FileVolumeMigrationOptions{Namespace: ns, SDDCName: migrationSDDCName}
}

func migrationSecret(source, document string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: csiConfigSecretName, Namespace: ns, ResourceVersion: "1",
			Annotations: map[string]string{FileVolumeSourceAnnotation: source, "retained": "metadata"},
		},
		Data: map[string][]byte{csiConfigSecretKey: []byte(document), "retained": []byte("data")},
	}
}

func migrationConfigMap(data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: FileVolumeConfigMapName, Namespace: ns, ResourceVersion: "1"},
		Data:       data,
	}
}

func getMigrationConfigMap(t *testing.T, c *fake.Clientset) *corev1.ConfigMap {
	t.Helper()
	cm, err := c.CoreV1().ConfigMaps(ns).Get(context.Background(), FileVolumeConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return cm
}

func TestMigrateFileVolumeConfig(t *testing.T) {
	tests := []struct {
		name      string
		secret    *corev1.Secret
		data      map[string]string
		defaults  FileVolumeMigrationOptions
		want      map[string]string
		wantError string
	}{
		{
			name:     "greenfield activation does not require targets",
			defaults: FileVolumeMigrationOptions{Namespace: ns, SDDCName: migrationSDDCName, Activated: true},
			want:     map[string]string{migrationActivationKey: "true", migrationTargetsKey: "", migrationInitKey: "true"},
		},
		{
			name:   "legacy enabled without targets survives adoption",
			secret: migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = true\n"),
			data:   map[string]string{"unrelated": "retained"},
			want: map[string]string{migrationActivationKey: "true", migrationTargetsKey: "",
				migrationInitKey: "true", "unrelated": "retained"},
		},
		{
			name: "legacy targets and disabled activation survive adoption",
			secret: migrationSecret("", migrationLegacyConfig+
				"fileVolumeActivated = false\ntargetvSANFileShareClusters = \"domain-c1,domain-c2\"\n"),
			defaults: FileVolumeMigrationOptions{Namespace: ns, SDDCName: migrationSDDCName, Activated: true},
			want: map[string]string{migrationActivationKey: "false", migrationTargetsKey: "domain-c1,domain-c2",
				migrationInitKey: "true"},
		},
		{
			name:   "v3 service account configuration retains current values",
			secret: migrationSecret("", migrationRuntimeConfig),
			data:   map[string]string{migrationActivationKey: "true", "unrelated": "retained"},
			want:   map[string]string{migrationActivationKey: "true", migrationInitKey: "true", "unrelated": "retained"},
		},
		{
			name:   "runtime ownership retains initialized API state",
			secret: migrationSecret(FileVolumeSourceRuntime, ""),
			data: map[string]string{migrationActivationKey: "true", migrationTargetsKey: "",
				migrationInitKey: "true", "unrelated": "retained"},
			want: map[string]string{migrationActivationKey: "true", migrationTargetsKey: "",
				migrationInitKey: "true", "unrelated": "retained"},
		},
		{
			name: "reinstall without Secret preserves initialized settings",
			data: map[string]string{migrationActivationKey: "true", migrationInitKey: "true"},
			want: map[string]string{migrationActivationKey: "true", migrationInitKey: "true"},
		},
		{
			name: "reinstall without Secret preserves v3 settings without initialized marker",
			data: map[string]string{migrationActivationKey: "true"},
			want: map[string]string{migrationActivationKey: "true", migrationInitKey: "true"},
		},
		{
			name:      "partial runtime configuration without Secret is not replaced",
			data:      map[string]string{migrationTargetsKey: "domain-c1"},
			wantError: "lacks activation",
		},
		{
			name:   "frozen legacy source resumes idempotently",
			secret: migrationSecret(FileVolumeSourceMigrating, migrationLegacyConfig+"fileVolumeActivated = true\n"),
			data:   map[string]string{migrationActivationKey: "true", migrationInitKey: "true"},
			want:   map[string]string{migrationActivationKey: "true", migrationInitKey: "true"},
		},
		{
			name:      "ambiguous initialized configuration is not overwritten",
			secret:    migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = false\n"),
			data:      map[string]string{migrationActivationKey: "true", migrationInitKey: "true"},
			wantError: "differs from frozen legacy settings",
		},
		{
			name:      "ambiguous v3 configuration without initialized marker is not overwritten",
			secret:    migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = false\n"),
			data:      map[string]string{migrationActivationKey: "true"},
			wantError: "differs from frozen legacy settings",
		},
		{
			name:      "migrating service account configuration is rejected",
			secret:    migrationSecret(FileVolumeSourceMigrating, migrationRuntimeConfig),
			data:      map[string]string{migrationActivationKey: "true"},
			wantError: "conflicts with service-account configuration",
		},
		{
			name:      "v3 runtime configuration cannot adopt an empty scaffold",
			secret:    migrationSecret("", migrationRuntimeConfig),
			wantError: "lacks activation",
		},
		{
			name:      "runtime marker cannot adopt an empty scaffold",
			secret:    migrationSecret(FileVolumeSourceRuntime, migrationRuntimeConfig),
			wantError: "lacks activation",
		},
		{
			name:      "runtime malformed activation is preserved for repair",
			secret:    migrationSecret(FileVolumeSourceRuntime, migrationRuntimeConfig),
			data:      map[string]string{migrationActivationKey: "invalid"},
			wantError: "activation is invalid",
		},
		{
			name:      "unrecognized ownership blocks adoption",
			secret:    migrationSecret("other", migrationLegacyConfig+"fileVolumeActivated = true\n"),
			wantError: "unrecognized",
		},
		{
			name:      "malformed legacy document is not logged or replaced",
			secret:    migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = invalid\n"),
			wantError: "cannot be parsed",
		},
		{
			name:      "missing legacy document blocks adoption",
			secret:    migrationSecret("", ""),
			wantError: "no configuration document",
		},
		{
			name:      "multiple legacy vCenters are not guessed",
			secret:    migrationSecret("", migrationLegacyConfig+"[VirtualCenter \"other.example.com\"]\n"),
			wantError: "must contain one vCenter",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.defaults
			if opts.Namespace == "" {
				opts = migrationOptions()
			}
			objects := []runtime.Object{migrationConfigMap(tc.data)}
			if tc.secret != nil {
				objects = append(objects, tc.secret)
			}
			c := fake.NewSimpleClientset(objects...)
			err := MigrateFileVolumeConfig(context.Background(), c, opts)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected error containing %q, got %v", tc.wantError, err)
				}
				if strings.Contains(err.Error(), "credential-sentinel") {
					t.Fatal("migration error exposed configuration credentials")
				}
				if !reflect.DeepEqual(getMigrationConfigMap(t, c).Data, tc.data) {
					t.Fatal("failed migration changed runtime configuration")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := getMigrationConfigMap(t, c).Data; !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("runtime data: got %#v, want %#v", got, tc.want)
			}
			if tc.secret != nil {
				got, err := c.CoreV1().Secrets(ns).Get(context.Background(), csiConfigSecretName, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got.Data, tc.secret.Data) || got.Annotations["retained"] != "metadata" {
					t.Fatal("migration changed the original CSI configuration or unrelated metadata")
				}
				if got.Annotations[FileVolumeSourceAnnotation] == FileVolumeSourceRuntime &&
					tc.secret.Annotations[FileVolumeSourceAnnotation] != FileVolumeSourceRuntime {
					t.Fatal("Job prematurely published runtime ownership")
				}
			}
			if err := MigrateFileVolumeConfig(context.Background(), c, opts); err != nil {
				t.Fatalf("repeated migration failed: %v", err)
			}
		})
	}
}

func TestFileVolumeMigrationConflictCapturesLatestLegacyUpdate(t *testing.T) {
	ctx := context.Background()
	secret := migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = false\n")
	c := fake.NewSimpleClientset(secret, migrationConfigMap(nil))
	updates := 0
	c.PrependReactor("update", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		update := action.(k8stesting.UpdateAction).GetObject().(*corev1.Secret)
		if updates == 1 {
			if update.ResourceVersion != "1" {
				t.Fatal("Secret freeze omitted the observed resourceVersion")
			}
			concurrent := secret.DeepCopy()
			concurrent.ResourceVersion = "2"
			concurrent.Data[csiConfigSecretKey] = []byte(migrationLegacyConfig + "fileVolumeActivated = true\n")
			if err := c.Tracker().Update(corev1.SchemeGroupVersion.WithResource("secrets"), concurrent, ns); err != nil {
				t.Fatal(err)
			}
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, secret.Name, errors.New("race"))
		}
		if update.ResourceVersion != "2" {
			t.Fatal("Secret freeze did not reload after a conflict")
		}
		return false, nil, nil
	})
	if err := MigrateFileVolumeConfig(ctx, c, migrationOptions()); err != nil {
		t.Fatal(err)
	}
	if updates != 2 || getMigrationConfigMap(t, c).Data[migrationActivationKey] != "true" {
		t.Fatal("concurrent activation was lost")
	}
}

func TestFileVolumeMigrationConflictPreservesRuntimeUpdate(t *testing.T) {
	cm := migrationConfigMap(map[string]string{migrationActivationKey: "false"})
	c := fake.NewSimpleClientset(migrationSecret(FileVolumeSourceRuntime, ""), cm)
	updates := 0
	c.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates != 1 {
			return false, nil, nil
		}
		concurrent := cm.DeepCopy()
		concurrent.ResourceVersion = "2"
		concurrent.Data[migrationActivationKey] = "true"
		concurrent.Data[migrationInitKey] = "true"
		if err := c.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), concurrent, ns); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, errors.New("race"))
	})
	if err := MigrateFileVolumeConfig(context.Background(), c, migrationOptions()); err != nil {
		t.Fatal(err)
	}
	if updates != 1 || getMigrationConfigMap(t, c).Data[migrationActivationKey] != "true" {
		t.Fatal("initialization overwrote concurrent runtime API state")
	}
}

func TestFileVolumeMigrationFailureRetainsRecoveryState(t *testing.T) {
	ctx := context.Background()
	c := fake.NewSimpleClientset(migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = true\n"),
		migrationConfigMap(nil))
	fail := true
	c.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		if fail {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"},
				FileVolumeConfigMapName, errors.New("denied"))
		}
		return false, nil, nil
	})
	if err := MigrateFileVolumeConfig(ctx, c, migrationOptions()); !apierrors.IsForbidden(err) {
		t.Fatalf("expected denied update, got %v", err)
	}
	secret, err := c.CoreV1().Secrets(ns).Get(ctx, csiConfigSecretName, metav1.GetOptions{})
	if err != nil || secret.Annotations[FileVolumeSourceAnnotation] != FileVolumeSourceMigrating {
		t.Fatalf("frozen source missing after failed migration: %v", err)
	}
	fail = false
	if err := MigrateFileVolumeConfig(ctx, c, migrationOptions()); err != nil {
		t.Fatal(err)
	}
	if getMigrationConfigMap(t, c).Data[migrationActivationKey] != "true" {
		t.Fatal("retry discarded the frozen activation")
	}
}

func TestFileVolumeMigrationRequiresExistingScaffold(t *testing.T) {
	secret := migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = true\n")
	c := fake.NewSimpleClientset(secret)
	if err := MigrateFileVolumeConfig(context.Background(), c, migrationOptions()); !apierrors.IsNotFound(err) {
		t.Fatalf("expected missing scaffold error, got %v", err)
	}
	for _, action := range c.Actions() {
		if action.GetVerb() != "get" {
			t.Fatalf("missing scaffold caused a mutation: %s", action.GetVerb())
		}
	}
}

func TestFileVolumeMigrationTrustedSeed(t *testing.T) {
	tests := []struct {
		name      string
		origin    string
		current   map[string]string
		want      string
		wantError bool
	}{
		{name: "VCDB preserves desired activation without targets", origin: fileVolumeMigrationVCDB, want: "true"},
		{name: "unmarked stale seed does not override frozen INI", want: "false"},
		{name: "matching prior VCDB initialization is retained", origin: fileVolumeMigrationVCDB,
			current: map[string]string{migrationActivationKey: "true"}, want: "true"},
		{name: "conflicting runtime settings are not overwritten by VCDB", origin: fileVolumeMigrationVCDB,
			current: map[string]string{migrationActivationKey: "false"}, wantError: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			seed := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: fileVolumeMigrationMapName, Namespace: ns,
					Annotations: map[string]string{fileVolumeMigrationOrigin: tc.origin}},
				Data: map[string]string{"fileVolumeActivated": "true", "targetvSANFileShareClusters": ""},
			}
			c := fake.NewSimpleClientset(seed, migrationConfigMap(tc.current),
				migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = false\n"))
			err := MigrateFileVolumeConfig(context.Background(), c, migrationOptions())
			if tc.wantError {
				if err == nil || !reflect.DeepEqual(getMigrationConfigMap(t, c).Data, tc.current) {
					t.Fatalf("conflicting settings were overwritten: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := getMigrationConfigMap(t, c).Data[migrationActivationKey]; got != tc.want {
				t.Fatalf("seed authority: got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestFileVolumeMigrationRejectsInvalidNamesBeforeMutation(t *testing.T) {
	for _, opts := range []FileVolumeMigrationOptions{
		{Namespace: ns},
		{Namespace: ns, SDDCName: " sddc-1 "},
		{Namespace: " invalid ", SDDCName: migrationSDDCName},
	} {
		c := fake.NewSimpleClientset()
		if err := MigrateFileVolumeConfig(context.Background(), c, opts); err == nil {
			t.Fatalf("invalid names accepted: %#v", opts)
		}
		if len(c.Actions()) != 0 {
			t.Fatal("invalid names caused API access")
		}
	}
}

func TestFileVolumeMigrationRequiresSuccessfulFreeze(t *testing.T) {
	c := fake.NewSimpleClientset(migrationConfigMap(nil),
		migrationSecret("", migrationLegacyConfig+"fileVolumeActivated = true\n"))
	c.PrependReactor("update", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"},
			csiConfigSecretName, errors.New("denied"))
	})
	if err := MigrateFileVolumeConfig(context.Background(), c, migrationOptions()); !apierrors.IsForbidden(err) {
		t.Fatalf("expected denied Secret freeze, got %v", err)
	}
	if getMigrationConfigMap(t, c).Data != nil {
		t.Fatal("failed Secret freeze still initialized runtime configuration")
	}
}
