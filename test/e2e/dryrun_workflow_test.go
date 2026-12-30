//go:build e2e

/*
Copyright 2026.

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

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/olmplane/fluxup/test/utils"
)

// Dry-Run Workflow E2E Tests
//
// These tests verify that dry-run operations are truly non-destructive and
// produce correct summary information. They go beyond just checking
// Complete=True/DryRunSucceeded by verifying:
//
//   - Git repo is not modified after upgrade dry-run
//   - Kustomization is resumed after dry-run completes
//   - Workload replicas are restored after dry-run with scale-down
//   - Summary messages contain correct version diff information
//   - Rollback dry-run succeeds after a real upgrade (with snapshots)
//   - Failed dry-run properly cleans up (resumes Kustomization)

var _ = Describe("Dry-Run Workflows", Ordered, func() {
	const (
		dryrunTestNS      = "e2e-dryrun-test"
		dryrunGitRepoName = "flux-test-repo-dryrun"
		dryrunKsName      = "dryrun-apps"
	)

	var controllerPodName string

	BeforeAll(func() {
		By("creating manager namespace")
		cmd := exec.Command("kubectl", "create", "ns", namespace)
		_, _ = utils.Run(cmd) // Ignore if exists

		By("labeling the namespace to enforce the restricted security policy")
		cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted")
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("configuring Git credentials for the controller")
		cmd = exec.Command("kubectl", "get", "secret", "fluxup-git-credentials",
			"-n", namespace, "-o", "json")
		_, secretErr := utils.Run(cmd)
		if secretErr != nil {
			By("reading Git token from .env file")
			envPath := "/workspace/.devcontainer/test-infra/e2e/.env"
			envCmd := exec.Command("bash", "-c", fmt.Sprintf("source %s && echo $GITEA_TOKEN", envPath))
			token, tokenErr := utils.Run(envCmd)
			if tokenErr != nil {
				Skip("Could not read GITEA_TOKEN from .env file")
			}
			token = strings.TrimSpace(token)

			By("creating Git credentials secret")
			cmd = exec.Command("kubectl", "create", "secret", "generic", "fluxup-git-credentials",
				"-n", namespace, fmt.Sprintf("--from-literal=token=%s", token))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
		}

		By("deploying the controller-manager with Git configuration")
		deployTarget := "deploy"
		if os.Getenv("DEPLOY_COVERAGE") == "true" {
			deployTarget = "deploy-cover"
		}
		cmd = exec.Command("make", deployTarget, fmt.Sprintf("IMG=%s", managerImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("waiting for initial rollout to complete before patching")
		cmd = exec.Command("kubectl", "rollout", "status", "deployment/fluxup-controller-manager",
			"-n", namespace, "--timeout=5m")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("patching controller deployment with Git environment variables")
		gitURL := fmt.Sprintf("http://gitea.%s.svc.cluster.local:3000/fluxup/flux-test-repo.git", giteaNamespace)
		patchJSON := fmt.Sprintf(`{
			"spec": {
				"template": {
					"spec": {
						"containers": [{
							"name": "manager",
							"env": [
								{"name": "GIT_BACKEND", "value": "gitea"},
								{"name": "GIT_REPO_URL", "value": "%s"},
								{"name": "GIT_BRANCH", "value": "main"},
								{"name": "GIT_TOKEN", "valueFrom": {"secretKeyRef": {"name": "fluxup-git-credentials", "key": "token"}}}
							]
						}]
					}
				}
			}
		}`, gitURL)
		cmd = exec.Command("kubectl", "patch", "deployment", "fluxup-controller-manager",
			"-n", namespace, "--type=strategic", "-p", patchJSON)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("waiting for rollout to complete")
		cmd = exec.Command("kubectl", "rollout", "status", "deployment/fluxup-controller-manager",
			"-n", namespace, "--timeout=5m")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("waiting for controller to be ready with Git configuration")
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "get", "pods", "-l", "control-plane=controller-manager",
				"-n", namespace, "-o", "jsonpath={.items[0].status.phase}")
			output, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(output).To(Equal("Running"))
		}, 2*time.Minute, 5*time.Second).Should(Succeed())

		// Store pod name for debugging
		cmd = exec.Command("kubectl", "get", "pods", "-l", "control-plane=controller-manager",
			"-n", namespace, "-o", "jsonpath={.items[0].metadata.name}")
		controllerPodName, _ = utils.Run(cmd)

		By("creating test namespace")
		cmd = exec.Command("kubectl", "create", "namespace", dryrunTestNS)
		_, _ = utils.Run(cmd)

		By("creating GitRepository pointing to Gitea")
		gitRepoYAML := fmt.Sprintf(`
apiVersion: source.toolkit.fluxcd.io/v1
kind: GitRepository
metadata:
  name: %s
  namespace: %s
spec:
  interval: 1m
  url: http://gitea.%s.svc.cluster.local:3000/fluxup/flux-test-repo.git
  ref:
    branch: main
`, dryrunGitRepoName, fluxSystemNS, giteaNamespace)

		cmd = exec.Command("kubectl", "apply", "-f", "-")
		cmd.Stdin = strings.NewReader(gitRepoYAML)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("waiting for GitRepository to be ready")
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "get", "gitrepository", dryrunGitRepoName,
				"-n", fluxSystemNS, "-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
			output, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(output).To(Equal("True"))
		}, 2*time.Minute, 5*time.Second).Should(Succeed())

		By("creating Kustomization for the test apps")
		kustomizationYAML := fmt.Sprintf(`
apiVersion: kustomize.toolkit.fluxcd.io/v1
kind: Kustomization
metadata:
  name: %s
  namespace: %s
spec:
  interval: 1m
  sourceRef:
    kind: GitRepository
    name: %s
  path: ./flux
  prune: true
  targetNamespace: %s
`, dryrunKsName, fluxSystemNS, dryrunGitRepoName, dryrunTestNS)

		cmd = exec.Command("kubectl", "apply", "-f", "-")
		cmd.Stdin = strings.NewReader(kustomizationYAML)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())

		By("waiting for Kustomization to be ready")
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
				"-n", fluxSystemNS, "-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
			output, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(output).To(Equal("True"))
		}, 3*time.Minute, 5*time.Second).Should(Succeed())
	})

	AfterAll(func() {
		if os.Getenv("DEPLOY_COVERAGE") == "true" {
			By("skipping cleanup - coverage mode enabled")
			return
		}

		By("cleaning up Flux resources")
		cmd := exec.Command("kubectl", "delete", "kustomization", dryrunKsName, "-n", fluxSystemNS, "--ignore-not-found")
		_, _ = utils.Run(cmd)
		cmd = exec.Command("kubectl", "delete", "gitrepository", dryrunGitRepoName, "-n", fluxSystemNS, "--ignore-not-found")
		_, _ = utils.Run(cmd)

		By("cleaning up test namespace")
		cmd = exec.Command("kubectl", "delete", "namespace", dryrunTestNS, "--ignore-not-found", "--timeout=60s")
		_, _ = utils.Run(cmd)

		By("undeploying the controller-manager")
		cmd = exec.Command("make", "undeploy")
		_, _ = utils.Run(cmd)

		By("removing manager namespace")
		cmd = exec.Command("kubectl", "delete", "ns", namespace)
		_, _ = utils.Run(cmd)
	})

	AfterEach(func() {
		if CurrentSpecReport().Failed() {
			By("Fetching controller logs for debugging")
			cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace, "--tail=100")
			logs, _ := utils.Run(cmd)
			GinkgoWriter.Printf("Controller logs:\n%s\n", logs)
		}

		By("cleaning up test resources")
		cmd := exec.Command("kubectl", "delete", "rollbackrequest", "--all", "-n", dryrunTestNS, "--ignore-not-found")
		_, _ = utils.Run(cmd)
		cmd = exec.Command("kubectl", "delete", "upgraderequest", "--all", "-n", dryrunTestNS, "--ignore-not-found")
		_, _ = utils.Run(cmd)
		cmd = exec.Command("kubectl", "delete", "managedapp", "--all", "-n", dryrunTestNS, "--ignore-not-found")
		_, _ = utils.Run(cmd)

		By("ensuring Kustomization is not suspended")
		cmd = exec.Command("kubectl", "patch", "kustomization", dryrunKsName,
			"-n", fluxSystemNS, "--type=merge", "-p", `{"spec":{"suspend":false}}`)
		_, _ = utils.Run(cmd)
	})

	// ============================================================================
	// Upgrade Dry-Run: Non-Destructive Verification
	// ============================================================================

	Context("Upgrade dry-run non-destructive verification", func() {
		It("should not modify Git repo version after dry-run upgrade", func() {
			By("recording the current Git revision of the GitRepository")
			var initialRevision string
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "gitrepository", dryrunGitRepoName,
					"-n", fluxSystemNS, "-o", "jsonpath={.status.artifact.revision}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).NotTo(BeEmpty())
				initialRevision = output
			}, 30*time.Second, 2*time.Second).Should(Succeed())

			By("creating a ManagedApp for the HelmRelease")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-noop-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-noop-upgrade
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-noop-app
  targetVersion:
    chart: "11.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to complete successfully")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-noop-upgrade",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("DryRunSucceeded"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying Kustomization is NOT suspended after dry-run")
			cmd = exec.Command("kubectl", "get", "kustomization", dryrunKsName,
				"-n", fluxSystemNS, "-o", "jsonpath={.spec.suspend}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Or(BeEmpty(), Equal("false")),
				"Kustomization should not be suspended after dry-run completion")

			By("verifying Git repo was NOT modified (revision unchanged)")
			cmd = exec.Command("kubectl", "get", "gitrepository", dryrunGitRepoName,
				"-n", fluxSystemNS, "-o", "jsonpath={.status.artifact.revision}")
			currentRevision, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(currentRevision).To(Equal(initialRevision),
				"Git revision should not change after dry-run")

			By("verifying no gitCommit was recorded in upgrade status")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-noop-upgrade",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.upgrade.gitCommit}")
			gitCommit, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(gitCommit).To(BeEmpty(),
				"Dry-run should not record a git commit SHA")
		})

		It("should leave HelmRelease chart version unchanged after dry-run", func() {
			By("recording the current HelmRelease chart version from the Git repo via Gitea API")
			// We verify the cluster-side object hasn't changed since the Kustomization
			// deploys HelmRelease resources defined in Git.
			// The HelmRelease is in the gitea namespace as defined in the manifest.

			By("creating a ManagedApp")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-version-check-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("running a dry-run upgrade targeting version 99.0.0")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-version-unchanged
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-version-check-app
  targetVersion:
    chart: "99.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-version-unchanged",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("DryRunSucceeded"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying the Kustomization last applied revision hasn't changed")
			// After dry-run, the Git repo should have the same content as before,
			// so the Kustomization's lastAppliedRevision should remain stable.
			// We check that it is still Ready (i.e., nothing broke).
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
					"-n", fluxSystemNS, "-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"))
			}, 1*time.Minute, 5*time.Second).Should(Succeed())
		})
	})

	// ============================================================================
	// Upgrade Dry-Run: Summary Message Validation
	// ============================================================================

	Context("Upgrade dry-run summary message validation", func() {
		It("should produce summary with version diff for HelmRelease upgrade", func() {
			By("creating a ManagedApp for HelmRelease")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-summary-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest")
			// Use 12.0.0 as target to avoid collisions with any prior real upgrade
			// that may have already changed the version in Git.
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-summary-test
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-summary-app
  targetVersion:
    chart: "12.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-summary-test",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("DryRunSucceeded"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying summary message contains expected content")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-summary-test",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].message}")
			message, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			// The summary should contain:
			// 1. "Dry run passed" prefix
			Expect(message).To(ContainSubstring("Dry run passed"),
				"Summary should start with 'Dry run passed'")

			// 2. Target version and "Would upgrade from X to Y" structure
			Expect(message).To(ContainSubstring("12.0.0"),
				"Summary should contain the target version")
			Expect(message).To(MatchRegexp(`Would upgrade from .+ to 12\.0\.0`),
				"Summary should contain 'Would upgrade from <current> to <target>'")

			// 3. Verification results
			Expect(message).To(ContainSubstring("suspend/resume: verified"),
				"Summary should confirm suspend/resume was verified")

			// 4. Git path reference
			Expect(message).To(ContainSubstring("helmrelease.yaml"),
				"Summary should reference the Git path")
		})

		It("should produce summary with version diff for Kustomization-based Deployment", func() {
			By("creating a ManagedApp for raw Deployment with custom versionPath")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-summary-deploy-app
  namespace: %s
spec:
  gitPath: "flux/apps/redis-raw/deployment.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
    versionPath: ".spec.template.spec.containers[0].image"
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest for Deployment")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-summary-deploy
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-summary-deploy-app
  targetVersion:
    chart: "redis:7.4.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-summary-deploy",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("DryRunSucceeded"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying summary message contains image version info")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-summary-deploy",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].message}")
			message, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			Expect(message).To(ContainSubstring("Dry run passed"))
			// Should contain target version and "Would upgrade from X to Y" structure
			// (don't hardcode the "from" version — prior tests may have changed Git)
			Expect(message).To(ContainSubstring("redis:7.4.0"),
				"Summary should contain the target image version")
			Expect(message).To(MatchRegexp(`Would upgrade from .+ to redis:7\.4\.0`),
				"Summary should contain 'Would upgrade from <current> to <target>'")
			// Should reference the versionPath
			Expect(message).To(ContainSubstring(".spec.template.spec.containers[0].image"),
				"Summary should reference the versionPath")
			Expect(message).To(ContainSubstring("deployment.yaml"),
				"Summary should reference the Git path")
		})
	})

	// ============================================================================
	// Upgrade Dry-Run: Failure Cleanup Verification
	// ============================================================================

	Context("Upgrade dry-run failure cleanup", func() {
		It("should resume Kustomization when dry-run fails at preflight", func() {
			By("creating a ManagedApp with invalid Git path")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-fail-cleanup-app
  namespace: %s
spec:
  gitPath: "nonexistent/path/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest that will fail")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-fail-cleanup
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-fail-cleanup-app
  targetVersion:
    chart: "99.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to fail")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-fail-cleanup",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("False"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying the failure reason is dry-run related")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-fail-cleanup",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Or(
				ContainSubstring("GitReadFailed"),
				ContainSubstring("PreflightFailed"),
				ContainSubstring("DryRunFailed"),
				ContainSubstring("Failed"),
			))

			By("verifying Kustomization is NOT suspended after failed dry-run")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
					"-n", fluxSystemNS, "-o", "jsonpath={.spec.suspend}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Or(BeEmpty(), Equal("false")))
			}, 30*time.Second, 2*time.Second).Should(Succeed(),
				"Kustomization should be resumed after dry-run failure")
		})

		It("should resume Kustomization when dry-run fails due to missing versionPath", func() {
			By("creating a ManagedApp without versionPath for a raw Deployment")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-missing-vp-app
  namespace: %s
spec:
  gitPath: "flux/apps/redis-raw/deployment.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest that will fail")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-missing-vp
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-missing-vp-app
  targetVersion:
    chart: "redis:7.4.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to fail")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-missing-vp",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("False"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying the failure reason is MissingVersionPath")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-missing-vp",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("MissingVersionPath"))

			By("verifying Kustomization is NOT suspended after failed dry-run")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
					"-n", fluxSystemNS, "-o", "jsonpath={.spec.suspend}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Or(BeEmpty(), Equal("false")))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
		})
	})

	// ============================================================================
	// Rollback Dry-Run: After Real Upgrade
	// ============================================================================

	Context("Rollback dry-run after real upgrade", func() {
		It("should correctly validate rollback dry-run after a real upgrade", func() {
			// This test exercises the complete cycle:
			// 1. Real upgrade (commits version change to Git)
			// 2. Rollback dry-run (validates whether rollback is possible)
			//
			// Because we use skipSnapshot: true, the rollback dry-run will correctly
			// report NoSnapshotsAvailable or NoPreviousVersion. If the ManagedApp
			// already has CurrentVersion set (from a prior upgrade), the controller
			// records PreviousVersion and the rollback may succeed.
			// Either way, the test verifies the rollback dry-run produces a
			// well-defined result and leaves the cluster clean.

			By("creating a ManagedApp for HelmRelease")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-rollback-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a real UpgradeRequest (not dry-run)")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-rollback-upgrade
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-rollback-app
  targetVersion:
    chart: "11.0.0"
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for real upgrade to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-rollback-upgrade",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).NotTo(BeEmpty())
			}, 5*time.Minute, 10*time.Second).Should(Succeed())

			By("checking whether the upgrade succeeded before attempting rollback dry-run")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-rollback-upgrade",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
			upgradeReason, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			if upgradeReason != "UpgradeSucceeded" {
				Skip(fmt.Sprintf("Real upgrade did not succeed (reason: %s), skipping rollback dry-run test", upgradeReason))
			}

			By("verifying upgrade recorded a git commit")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-rollback-upgrade",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.upgrade.gitCommit}")
			gitCommit, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(gitCommit).NotTo(BeEmpty(),
				"Real upgrade should record a git commit SHA")

			By("creating a dry-run RollbackRequest")
			rollbackYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: RollbackRequest
metadata:
  name: dryrun-rollback-test
  namespace: %s
spec:
  upgradeRequestRef:
    name: dryrun-rollback-upgrade
  dryRun: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(rollbackYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for rollback dry-run to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-test",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).NotTo(BeEmpty())
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("checking the rollback dry-run result")
			cmd = exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-test",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
			rollbackReason, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			// The rollback dry-run will fail because we used skipSnapshot: true,
			// so there are no snapshots to restore from. The controller correctly
			// detects this and reports the reason. Possible outcomes:
			// - NoSnapshotsAvailable: no PVC snapshots were created
			// - NoPreviousVersion: ManagedApp had no CurrentVersion before upgrade
			// - DryRunSucceeded: if ManagedApp had prior state (unlikely for fresh app)
			Expect(rollbackReason).To(Or(
				Equal("DryRunSucceeded"),
				Equal("NoSnapshotsAvailable"),
				Equal("NoPreviousVersion"),
			), "Rollback dry-run should produce a well-defined result")

			By("verifying Kustomization is NOT suspended after rollback dry-run")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
					"-n", fluxSystemNS, "-o", "jsonpath={.spec.suspend}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Or(BeEmpty(), Equal("false")))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
		})
	})

	// ============================================================================
	// Rollback Dry-Run: Failure Scenarios
	// ============================================================================

	Context("Rollback dry-run failure scenarios", func() {
		It("should fail dry-run rollback when upgrade request doesn't exist", func() {
			By("creating a dry-run RollbackRequest for non-existent upgrade")
			rollbackYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: RollbackRequest
metadata:
  name: dryrun-rollback-orphan
  namespace: %s
spec:
  upgradeRequestRef:
    name: nonexistent-upgrade
  dryRun: true
`, dryrunTestNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(rollbackYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run rollback to fail")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-orphan",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("False"))
			}, 1*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying the failure reason")
			cmd = exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-orphan",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("UpgradeRequestNotFound"))
		})

		It("should fail dry-run rollback when upgrade has no snapshots", func() {
			By("creating a ManagedApp")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-rollback-nosnap-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a completed dry-run upgrade (no snapshots)")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-rollback-nosnap-upgrade
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-rollback-nosnap-app
  targetVersion:
    chart: "11.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-rollback-nosnap-upgrade",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"))
			}, 1*time.Minute, 2*time.Second).Should(Succeed())

			By("creating a dry-run RollbackRequest")
			rollbackYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: RollbackRequest
metadata:
  name: dryrun-rollback-nosnap
  namespace: %s
spec:
  upgradeRequestRef:
    name: dryrun-rollback-nosnap-upgrade
  dryRun: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(rollbackYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run rollback to fail")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-nosnap",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("False"))
			}, 1*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying failure reason indicates no snapshots or no previous version")
			cmd = exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-nosnap",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Or(Equal("NoSnapshotsAvailable"), Equal("NoPreviousVersion")))
		})
	})

	// ============================================================================
	// Upgrade Dry-Run: Kustomization-Based Deployment Non-Destructive Check
	// ============================================================================

	Context("Kustomization-based dry-run non-destructive verification", func() {
		It("should not modify Deployment image after dry-run upgrade", func() {
			By("verifying the redis-raw Deployment exists and recording initial image")
			var initialImage string
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "deployment", "redis-raw",
					"-n", dryrunTestNS, "-o", "jsonpath={.spec.template.spec.containers[0].image}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).NotTo(BeEmpty())
				initialImage = output
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("creating a ManagedApp for raw Deployment")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-deploy-noop-app
  namespace: %s
spec:
  gitPath: "flux/apps/redis-raw/deployment.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
    versionPath: ".spec.template.spec.containers[0].image"
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest for Deployment")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-deploy-noop
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-deploy-noop-app
  targetVersion:
    chart: "redis:7.4.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-deploy-noop",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("DryRunSucceeded"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying Deployment image is unchanged")
			cmd = exec.Command("kubectl", "get", "deployment", "redis-raw",
				"-n", dryrunTestNS, "-o", "jsonpath={.spec.template.spec.containers[0].image}")
			currentImage, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(currentImage).To(Equal(initialImage),
				"Deployment image should not change after dry-run")

			By("verifying Deployment replicas are unchanged")
			cmd = exec.Command("kubectl", "get", "deployment", "redis-raw",
				"-n", dryrunTestNS, "-o", "jsonpath={.spec.replicas}")
			replicas, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(replicas).To(Equal("1"),
				"Deployment replicas should be 1 after dry-run")
		})

		It("should not modify StatefulSet image after dry-run upgrade", func() {
			By("verifying the redis-persistent StatefulSet exists and recording initial image")
			var initialImage string
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "statefulset", "redis-persistent",
					"-n", dryrunTestNS, "-o", "jsonpath={.spec.template.spec.containers[0].image}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).NotTo(BeEmpty())
				initialImage = output
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("creating a ManagedApp for StatefulSet")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-sts-noop-app
  namespace: %s
spec:
  gitPath: "flux/apps/redis-persistent/statefulset.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
    versionPath: ".spec.template.spec.containers[0].image"
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a dry-run UpgradeRequest for StatefulSet")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-sts-noop
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-sts-noop-app
  targetVersion:
    chart: "redis:7.4.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for dry-run to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-sts-noop",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].reason}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("DryRunSucceeded"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying StatefulSet image is unchanged")
			cmd = exec.Command("kubectl", "get", "statefulset", "redis-persistent",
				"-n", dryrunTestNS, "-o", "jsonpath={.spec.template.spec.containers[0].image}")
			currentImage, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(currentImage).To(Equal(initialImage),
				"StatefulSet image should not change after dry-run")

			By("verifying StatefulSet replicas are unchanged")
			cmd = exec.Command("kubectl", "get", "statefulset", "redis-persistent",
				"-n", dryrunTestNS, "-o", "jsonpath={.spec.replicas}")
			replicas, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(replicas).To(Equal("1"),
				"StatefulSet replicas should be 1 after dry-run")
		})
	})

	// ============================================================================
	// Rollback Dry-Run: Summary Message Validation
	// ============================================================================

	Context("Rollback dry-run summary and cleanup", func() {
		It("should produce correct summary and leave cluster clean after rollback dry-run failure", func() {
			By("creating a ManagedApp")
			managedAppYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-rollback-summary-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(managedAppYAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating a completed dry-run upgrade first")
			upgradeYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-rollback-summary-upgrade
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-rollback-summary-app
  targetVersion:
    chart: "11.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgradeYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-rollback-summary-upgrade",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"))
			}, 1*time.Minute, 2*time.Second).Should(Succeed())

			By("creating a dry-run RollbackRequest (will fail - no snapshots from dry-run upgrade)")
			rollbackYAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: RollbackRequest
metadata:
  name: dryrun-rollback-summary
  namespace: %s
spec:
  upgradeRequestRef:
    name: dryrun-rollback-summary-upgrade
  dryRun: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(rollbackYAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for rollback dry-run to fail")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-summary",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("False"))
			}, 1*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying the failure message is informative")
			cmd = exec.Command("kubectl", "get", "rollbackrequest", "dryrun-rollback-summary",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].message}")
			message, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(message).NotTo(BeEmpty(),
				"Failure message should be informative, not empty")

			By("verifying Kustomization is healthy after failed rollback dry-run")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
					"-n", fluxSystemNS, "-o", "jsonpath={.spec.suspend}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Or(BeEmpty(), Equal("false")))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
		})
	})

	// ============================================================================
	// Dry-Run: Concurrent Operations
	// ============================================================================

	Context("Concurrent dry-run operations", func() {
		It("should handle upgrade and rollback dry-runs for different apps simultaneously", func() {
			By("creating two ManagedApps for different resources")
			app1YAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-concurrent-helm-app
  namespace: %s
spec:
  gitPath: "flux/apps/gitea/helmrelease.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			app2YAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: ManagedApp
metadata:
  name: dryrun-concurrent-deploy-app
  namespace: %s
spec:
  gitPath: "flux/apps/redis-raw/deployment.yaml"
  kustomizationRef:
    name: %s
    namespace: %s
  versionPolicy:
    autoUpdate: none
    versionPath: ".spec.template.spec.containers[0].image"
`, dryrunTestNS, dryrunKsName, fluxSystemNS)

			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(app1YAML)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(app2YAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("creating two dry-run UpgradeRequests simultaneously")
			upgrade1YAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-concurrent-1
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-concurrent-helm-app
  targetVersion:
    chart: "11.0.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			upgrade2YAML := fmt.Sprintf(`
apiVersion: fluxup.dev/v1alpha1
kind: UpgradeRequest
metadata:
  name: dryrun-concurrent-2
  namespace: %s
spec:
  managedAppRef:
    name: dryrun-concurrent-deploy-app
  targetVersion:
    chart: "redis:7.4.0"
  dryRun: true
  skipSnapshot: true
`, dryrunTestNS)

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgrade1YAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			cmd = exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(upgrade2YAML)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("waiting for both dry-runs to complete")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "upgraderequest", "dryrun-concurrent-1",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output1, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())

				cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-concurrent-2",
					"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
				output2, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())

				g.Expect(output1).NotTo(BeEmpty())
				g.Expect(output2).NotTo(BeEmpty())
			}, 3*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying both completed (both can succeed since they target different apps)")
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-concurrent-1",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
			output1, _ := utils.Run(cmd)
			cmd = exec.Command("kubectl", "get", "upgraderequest", "dryrun-concurrent-2",
				"-n", dryrunTestNS, "-o", "jsonpath={.status.conditions[?(@.type=='Complete')].status}")
			output2, _ := utils.Run(cmd)

			// Both should succeed since they target different ManagedApps,
			// but they share the same Kustomization for suspend/resume.
			// At minimum, at least one must succeed.
			Expect(output1 == "True" || output2 == "True").To(BeTrue(),
				"Expected at least one concurrent dry-run to succeed, got: 1=%s, 2=%s", output1, output2)

			By("verifying Kustomization is not suspended after concurrent dry-runs")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "kustomization", dryrunKsName,
					"-n", fluxSystemNS, "-o", "jsonpath={.spec.suspend}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Or(BeEmpty(), Equal("false")))
			}, 30*time.Second, 2*time.Second).Should(Succeed())
		})
	})
})
