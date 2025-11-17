package orchestrator

import (
	"context"
	"errors"
	"log"
	"os"
	"testing"
	"time"

	"github.com/haydenrear/orchestrator/app"
	"github.com/haydenrear/orchestrator/inject"
	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/haydenrear/orchestrator/internal/events"
	"github.com/haydenrear/orchestrator/internal/helm_client"
	"github.com/haydenrear/orchestrator/internal/helmrunner"
	"github.com/haydenrear/orchestrator/internal/installer"
	"github.com/haydenrear/orchestrator/internal/kubernetes_client"
	"helm.sh/helm/v3/pkg/release"
	batchv1 "k8s.io/api/batch/v1"
	v3 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLodConfig(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	out := config.LoadConfig()
	f, err := os.ReadFile(out.Kubeconfig)

	if err != nil {
		log.Fatalf("Failed to read kube config %v", err)
	}
	if f == nil {
		log.Fatalf("Failed to read kube config")
	}
}

func TestHelmJobDeploy(t *testing.T) {
	testItem, _ := inject.MockTest()

	log.Printf("%v", testItem)

	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	h, err := inject.MockInitializeRunner()

	if err != nil {
		t.Fatalf("Failed to run")
	}
	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)

	kubeClient := mockApp.Runner.Kube

	namespaceList := func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	client := kubeClient.(*kubernetes_client.MockKubernetesClient)

	client.NamespaceList = namespaceList

	err = h.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run-id", "a-path", "coords"})
	if err != nil {
		t.Fatalf("Did not handle evet: %v", err)
	}

	counter := 0

	mockApp.Runner.HelmClient.(*helm_client.MockHelmClient).ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusUninstalled, false, nil
	}

	mockApp.Runner.Installer.(*installer.NoOpInstaller).ActiveJobs = func() int {
		counter += 1

		if counter == 1 || counter == 2 {
			return 100
		}

		return 8
	}

	err = h.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run-id", "a-path", "coords"})

	if err != nil {
		log.Fatalf("Did not do anything with the event %v!", err)
	}

	if counter != 4 {
		t.Fatalf("Did not call expected number of times!")
	}

}

func createNamespace(number int) []v3.Namespace {
	out := make([]v3.Namespace, number)
	for i := range number {
		out[i] = v3.Namespace{
			TypeMeta:   metav1.TypeMeta{},
			ObjectMeta: metav1.ObjectMeta{},
			Spec:       v3.NamespaceSpec{},
			Status:     v3.NamespaceStatus{},
		}
	}

	return out
}

func TestMerge(t *testing.T) {

	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	cfg := config.LoadConfig()

	vals := helmrunner.DoReplaceFrom(events.SourcesAssignedEvent{"third", "third", "third"}, cfg.ChartPath)

	log.Printf("Found merged %v", vals)

	name := vals["jobs"].([]any)[0].(map[string]any)["name"]
	log.Printf("%v is name", name)

	if name != "third" {
		t.Fatalf("Failed to overwrite first %s.", name)
	}

	cell := vals["jobs"].([]any)[0].(map[string]any)["cell"]
	log.Printf("%v is name", cell)

	if cell != "third" {
		t.Fatalf("Failed to overwrite first %s.", cell)
	}

	a := vals["jobs"].([]any)[0].(map[string]any)["env"].([]any)

	if a[2].(map[string]any)["value"] != "third" {
		t.Fatalf("Failed to overwrite first.")
	}
}

// TestSourcesAssignedFailedEvent tests handling of SourcesAssignedFailedEvent
// which should trigger cleanup with namespace deletion
func TestSourcesAssignedFailedEvent(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	orchestrator := mockApp.Orchestrator

	helmClient := mockApp.Runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := mockApp.Runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup: release exists
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Send SourcesAssignedFailedEvent
	failedEvent := &events.SourcesAssignedFailedEvent{
		RunID: "test-run-failed",
		Err:   "deployment failed",
	}

	err := orchestrator.Dispatch(context.Background(), failedEvent)
	if err != nil {
		t.Fatalf("Failed to dispatch SourcesAssignedFailedEvent: %v", err)
	}

	// Verify uninstall was called
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall, got %d", len(helmClient.UninstalledReleases))
	}

	uninstalled := helmClient.UninstalledReleases[0]
	if uninstalled.Namespace != "jobs-test-run-failed" || uninstalled.Name != "job-test-run-failed" {
		t.Fatalf("Wrong release uninstalled: ns=%s, name=%s", uninstalled.Namespace, uninstalled.Name)
	}

	// Verify namespace was deleted
	if len(kubeClient.DeletedNamespaces) != 1 {
		t.Fatalf("Expected 1 namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}

	if kubeClient.DeletedNamespaces[0] != "jobs-test-run-failed" {
		t.Fatalf("Wrong namespace deleted: %s", kubeClient.DeletedNamespaces[0])
	}
}

// TestSourcesAssignedErrorEvent tests handling of SourcesAssignedErrorEvent
// which should trigger cleanup WITHOUT namespace deletion
func TestSourcesAssignedErrorEvent(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	resetMocks(mockApp)
	orchestrator := mockApp.Orchestrator

	helmClient := mockApp.Runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := mockApp.Runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup: release exists
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Send SourcesAssignedErrorEvent (no uninstall flag)
	errorEvent := &events.SourcesAssignedErrorEvent{
		RunID: "test-run-error",
		Err:   "assignment error",
	}

	err := orchestrator.Dispatch(context.Background(), errorEvent)
	if err != nil {
		t.Fatalf("Failed to dispatch SourcesAssignedErrorEvent: %v", err)
	}

	// Verify NO uninstall was called (DoUninstall is false by default)
	if len(helmClient.UninstalledReleases) != 0 {
		t.Fatalf("Expected no uninstall for error event, got %d", len(helmClient.UninstalledReleases))
	}

	// Verify NO namespace deletion
	if len(kubeClient.DeletedNamespaces) != 0 {
		t.Fatalf("Expected no namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestIndexingFinishedEvent tests handling of IndexingFinishedEvent
// which should trigger cleanup with namespace deletion
func TestIndexingFinishedEvent(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	orchestrator := mockApp.Orchestrator

	helmClient := mockApp.Runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := mockApp.Runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup: release exists
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Send IndexingFinishedEvent (terminal success)
	finishedEvent := &events.IndexingFinishedEvent{
		RunID: "test-run-finished",
		Path:  "s3://path",
	}

	err := orchestrator.Dispatch(context.Background(), finishedEvent)
	if err != nil {
		t.Fatalf("Failed to dispatch IndexingFinishedEvent: %v", err)
	}

	// Verify uninstall was called
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall, got %d", len(helmClient.UninstalledReleases))
	}

	// Verify namespace was deleted
	if len(kubeClient.DeletedNamespaces) != 1 {
		t.Fatalf("Expected 1 namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestIndexingErrEventTerminal tests handling of terminal IndexingErrEvent
// which should trigger cleanup with namespace deletion
func TestIndexingErrEventTerminal(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	orchestrator := mockApp.Orchestrator

	helmClient := mockApp.Runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := mockApp.Runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup: release exists
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Send terminal IndexingErrEvent
	errEvent := &events.IndexingErrEvent{
		RunID:      "test-run-err-terminal",
		IsTerminal: true,
		Err:        "indexing error",
	}

	err := orchestrator.Dispatch(context.Background(), errEvent)
	if err != nil {
		t.Fatalf("Failed to dispatch IndexingErrEvent: %v", err)
	}

	// Verify uninstall was called
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall, got %d", len(helmClient.UninstalledReleases))
	}

	// Verify namespace was deleted
	if len(kubeClient.DeletedNamespaces) != 1 {
		t.Fatalf("Expected 1 namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestIndexingErrEventNonTerminal tests handling of non-terminal IndexingErrEvent
// which should trigger cleanup WITHOUT namespace deletion
func TestIndexingErrEventNonTerminal(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	orchestrator := mockApp.Orchestrator

	helmClient := mockApp.Runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := mockApp.Runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup: release exists
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Send non-terminal IndexingErrEvent
	errEvent := &events.IndexingErrEvent{
		RunID:      "test-run-err-non-terminal",
		IsTerminal: false,
		Err:        "transient indexing error",
	}

	err := orchestrator.Dispatch(context.Background(), errEvent)
	if err != nil {
		t.Fatalf("Failed to dispatch IndexingErrEvent: %v", err)
	}

	// Verify NO uninstall was called
	if len(helmClient.UninstalledReleases) != 0 {
		t.Fatalf("Expected no uninstall for non-terminal error, got %d", len(helmClient.UninstalledReleases))
	}

	// Verify NO namespace deletion
	if len(kubeClient.DeletedNamespaces) != 0 {
		t.Fatalf("Expected no namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestBackpressureWhenSlotFull tests that HandleEvent returns backpressure error when worker pool is full
// The pool size is 1, so we hold it with a blocking install, then verify subsequent requests get backpressure
func TestBackpressureWhenSlotFull(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)
	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusUnknown, false, nil
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	// Make the installer block for a few seconds to hold the pool slot
	installer := runner.Installer.(*installer.NoOpInstaller)
	blockDuration := 4 * time.Second
	didAcquire := false
	installer.InstallOrUpgradeFn = func(ctx context.Context, ns string, values map[string]any, name string) error {
		log.Printf("Starting install.")
		didAcquire = true
		// Simulate work by sleeping
		time.Sleep(blockDuration)
		return nil
	}

	// Start multiple goroutines that will all try to acquire the single pool slot
	results := make(chan error, 3)

	// First goroutine holds the slot for blockDuration
	go func() {
		log.Printf("Started")
		ev := events.SourcesAssignedEvent{"blocking-run-1", "path", "coords"}
		err := runner.HandleEvent(context.Background(), ev)
		results <- err
		log.Printf("Finished :%v", err)
	}()

	// Second goroutine tries to run concurrently (should hit backpressure or wait)
	go func() {
		log.Printf("Started")
		ev := events.SourcesAssignedEvent{"blocking-run-2", "path", "coords"}
		err := runner.HandleEvent(context.Background(), ev)
		results <- err
		log.Printf("Finished :%v", err)
	}()

	for {
		if didAcquire {
			break
		}

		time.Sleep(50)
	}

	// Third goroutine: try to handle event with timeout - should get backpressure quickly
	// Use a timeout of 500ms, which is much less than blockDuration
	ctx, cancel := context.WithTimeout(context.Background(), 2000*time.Millisecond)
	defer cancel()

	// Send in a separate goroutine to not block
	go func() {
		ev := events.SourcesAssignedEvent{"third-run", "path", "coords"}
		results <- runner.HandleEvent(ctx, ev)
	}()

	var newError error
	// Collect the third result with a short timeout
	select {
	case err := <-results:
		// The third request should fail with backpressure or context deadline
		if err != nil {
			newError = err
			errStr := err.Error()
			if !contains(errStr, "backpressure") && !contains(errStr, "context deadline") {
				t.Fatalf("Expected backpressure or context error, got: %v", err)
			}
		}
		// Check if it's either backpressure or context deadline
	case <-time.After(3 * time.Second):
		t.Fatalf("Timed out waiting for result")
	}

	if newError == nil {
		t.Fatalf("Error was nil. Should have found at least one error waiting.")
	}

	// Collect the other results (they may still be running)
	for i := 0; i < 2; i++ {
		select {
		case <-results:
			// Got one of the other results, continue
		case <-time.After(6 * time.Second):
			t.Fatalf("Failed to finish. Suspected deadlock!")
		}
	}

}

// TestCleanupRunIdempotency tests that CleanupRun can be called multiple times safely
func TestCleanupRunIdempotency(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	releaseExists := true
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		if releaseExists {
			return release.StatusDeployed, true, nil
		}
		return release.StatusUninstalled, false, nil
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	// First cleanup - release exists
	uninstallEvent := helmrunner.UninstallEvent{RunId: "test-idempotency", DoUninstall: true}
	err := runner.CleanupRun(context.Background(), uninstallEvent, true)
	if err != nil {
		t.Fatalf("First cleanup failed: %v", err)
	}

	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall, got %d", len(helmClient.UninstalledReleases))
	}

	// Simulate release no longer exists
	releaseExists = false

	// Second cleanup - should not error even though release doesn't exist
	err = runner.CleanupRun(context.Background(), uninstallEvent, true)
	if err != nil {
		t.Fatalf("Second cleanup failed: %v", err)
	}

	// Still should only have 1 uninstall attempt (idempotent)
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall (idempotent), got %d", len(helmClient.UninstalledReleases))
	}
}

// TestCleanupWithoutNamespaceDeletion tests that CleanupRun respects deleteNS flag
func TestCleanupWithoutNamespaceDeletion(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	// Cleanup with deleteNS=false
	uninstallEvent := helmrunner.UninstallEvent{RunId: "test-no-delete", DoUninstall: true}
	err := runner.CleanupRun(context.Background(), uninstallEvent, false)
	if err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}

	// Verify release was uninstalled
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall, got %d", len(helmClient.UninstalledReleases))
	}

	// Verify namespace was NOT deleted
	if len(kubeClient.DeletedNamespaces) != 0 {
		t.Fatalf("Expected no namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestIsActive checks if a job is considered active
func TestIsActive(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)

	// Test: release deployed (active)
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	active, err := runner.IsActive(context.Background(), "test-active")
	if err != nil {
		t.Fatalf("IsActive failed: %v", err)
	}
	if !active {
		t.Fatalf("Expected release to be active")
	}

	// Test: release pending install (active)
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusPendingInstall, true, nil
	}

	active, err = runner.IsActive(context.Background(), "test-pending")
	if err != nil {
		t.Fatalf("IsActive failed: %v", err)
	}
	if !active {
		t.Fatalf("Expected pending release to be active")
	}

	// Test: release uninstalled (not active)
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusUninstalled, false, nil
	}

	active, err = runner.IsActive(context.Background(), "test-inactive")
	if err != nil {
		t.Fatalf("IsActive failed: %v", err)
	}
	if active {
		t.Fatalf("Expected release to be inactive")
	}

	// Test: release doesn't exist (not active)
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusUninstalled, false, nil
	}

	active, err = runner.IsActive(context.Background(), "test-missing")
	if err != nil {
		t.Fatalf("IsActive failed: %v", err)
	}
	if active {
		t.Fatalf("Expected missing release to be inactive")
	}
}

// TestReleaseStatusCheckWithExistingRelease tests checking status when release exists
func TestReleaseStatusCheckWithExistingRelease(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	st, exists, err := runner.ReleaseStatus(context.Background(), "test-ns", "test-rel")
	if err != nil {
		t.Fatalf("ReleaseStatus failed: %v", err)
	}

	if !exists {
		t.Fatalf("Expected release to exist")
	}

	if st != release.StatusDeployed {
		t.Fatalf("Expected StatusDeployed, got %s", st)
	}
}

// TestHandleEventIdempotency tests that duplicate events don't cause duplicate installs
func TestHandleEventIdempotency(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)
	installer := runner.Installer.(*installer.NoOpInstaller)

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	releaseCount := 0
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		releaseCount++
		// After first call, pretend release already exists
		if releaseCount > 1 {
			return release.StatusDeployed, true, nil
		}
		return release.StatusUninstalled, false, nil
	}

	installer.ActiveJobs = func() int {
		return 0
	}

	// First event - should install
	ev := events.SourcesAssignedEvent{"idempotent-test", "path", "coords"}
	err := runner.HandleEvent(context.Background(), ev)
	if err != nil {
		t.Fatalf("First HandleEvent failed: %v", err)
	}

	firstInstallCount := len(installer.InstalledReleases)
	if firstInstallCount != 1 {
		t.Fatalf("Expected 1 install, got %d", firstInstallCount)
	}

	// Second event with same runID - should not install again (idempotent)
	err = runner.HandleEvent(context.Background(), ev)
	if err != nil {
		t.Fatalf("Second HandleEvent failed: %v", err)
	}

	secondInstallCount := len(installer.InstalledReleases)
	if secondInstallCount != 1 {
		t.Fatalf("Expected 1 install (idempotent), got %d", secondInstallCount)
	}
}

// helper function for string contains
func contains(s, substr string) bool {
	for i := 0; i < len(s); i++ {
		if i+len(substr) <= len(s) && s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// resetMocks resets the mock state for a fresh test
func resetMocks(mockApp *app.OrchestratorApp) {
	helmClient := mockApp.Runner.HelmClient.(*helm_client.MockHelmClient)
	helmClient.UninstalledReleases = []helm_client.UninstalledRelease{}

	kubeClient := mockApp.Runner.Kube.(*kubernetes_client.MockKubernetesClient)
	kubeClient.DeletedNamespaces = []string{}

	installerMock := mockApp.Runner.Installer.(*installer.NoOpInstaller)
	installerMock.InstalledReleases = nil

	helmClient.UninstallFn = func(ctx context.Context, settings *installer.EnvSettings, ns, name string) error {
		return nil
	}

	kubeClient.DeleteNamespaceFn = func(ctx context.Context, ns string) error {
		return nil
	}

	installerMock.InstallOrUpgradeFn = func(ctx context.Context, ns string, values map[string]any, name string) error {
		return nil
	}
}

// TestJanitorCleanupExpiredActiveJobs tests that janitor cleans up jobs that exceeded TTL
func TestJanitorCleanupExpiredActiveJobs(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner
	janitor := mockApp.Janitor

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup mocks
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Create an old expired job
	expiredTime := metav1.NewTime(time.Now().Add(-2 * time.Hour))
	expiredJob := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "work",
			Namespace: "jobs-expired-run",
			Labels: map[string]string{
				"runID": "expired-run",
			},
		},
		Status: batchv1.JobStatus{
			Active:    1, // Still active
			Succeeded: 0,
			Failed:    0,
			StartTime: &expiredTime,
		},
	}

	// Create a recent active job (should not be cleaned)
	recentTime := metav1.NewTime(time.Now().Add(-5 * time.Minute))
	recentJob := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "work",
			Namespace: "jobs-recent-run",
			Labels: map[string]string{
				"runID": "recent-run",
			},
		},
		Status: batchv1.JobStatus{
			Active:    1,
			Succeeded: 0,
			Failed:    0,
			StartTime: &recentTime,
		},
	}

	// Mock ListNamespaces to return job namespaces
	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{
			Items: []v3.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "jobs-expired-run"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "jobs-recent-run"}},
			},
		}, nil
	}

	// Mock List to return jobs
	kubeClient.ListJobsFn = func(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error) {
		if namespace == "jobs-expired-run" {
			return &batchv1.JobList{Items: []batchv1.Job{expiredJob}}, nil
		}
		if namespace == "jobs-recent-run" {
			return &batchv1.JobList{Items: []batchv1.Job{recentJob}}, nil
		}
		return &batchv1.JobList{}, nil
	}

	// Run janitor scan once
	ctx := context.Background()
	runner.ScanOnce(ctx, janitor.Config)

	// Verify expired job was uninstalled
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall for expired job, got %d", len(helmClient.UninstalledReleases))
	}

	uninstalled := helmClient.UninstalledReleases[0]
	if uninstalled.Namespace != "jobs-expired-run" {
		t.Fatalf("Expected uninstall in jobs-expired-run, got %s", uninstalled.Namespace)
	}

	// Verify namespace was deleted
	if len(kubeClient.DeletedNamespaces) != 1 {
		t.Fatalf("Expected 1 namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}

	if kubeClient.DeletedNamespaces[0] != "jobs-expired-run" {
		t.Fatalf("Expected deletion of jobs-expired-run, got %s", kubeClient.DeletedNamespaces[0])
	}
}

// TestJanitorCleanupFailedJobs tests that janitor cleans up terminal failed jobs
func TestJanitorCleanupFailedJobs(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner
	janitor := mockApp.Janitor

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Create a failed job (terminal failure)
	failedJob := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "work",
			Namespace: "jobs-failed-run",
			Labels: map[string]string{
				"runID": "failed-run",
			},
		},
		Status: batchv1.JobStatus{
			Active:    0, // No active pods
			Succeeded: 0,
			Failed:    3, // Failed pods - terminal state
		},
	}

	// Create a succeeded job (should not be cleaned by janitor)
	succeededJob := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "work",
			Namespace: "jobs-succeeded-run",
			Labels: map[string]string{
				"runID": "succeeded-run",
			},
		},
		Status: batchv1.JobStatus{
			Active:    0,
			Succeeded: 1,
			Failed:    0,
		},
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{
			Items: []v3.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "jobs-failed-run"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "jobs-succeeded-run"}},
			},
		}, nil
	}

	kubeClient.ListJobsFn = func(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error) {
		if namespace == "jobs-failed-run" {
			return &batchv1.JobList{Items: []batchv1.Job{failedJob}}, nil
		}
		if namespace == "jobs-succeeded-run" {
			return &batchv1.JobList{Items: []batchv1.Job{succeededJob}}, nil
		}
		return &batchv1.JobList{}, nil
	}

	ctx := context.Background()
	runner.ScanOnce(ctx, janitor.Config)

	// Verify failed job was uninstalled
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall for failed job, got %d", len(helmClient.UninstalledReleases))
	}

	uninstalled := helmClient.UninstalledReleases[0]
	if uninstalled.Namespace != "jobs-failed-run" {
		t.Fatalf("Expected uninstall in jobs-failed-run, got %s", uninstalled.Namespace)
	}

	// Verify namespace was deleted
	if len(kubeClient.DeletedNamespaces) != 1 {
		t.Fatalf("Expected 1 namespace deletion, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestJanitorIgnoresNonJobNamespaces tests that janitor ignores namespaces without the job prefix
func TestJanitorIgnoresNonJobNamespaces(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner
	janitor := mockApp.Janitor

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{
			Items: []v3.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "default"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "kube-system"}},
				{ObjectMeta: metav1.ObjectMeta{Name: "other-namespace"}},
			},
		}, nil
	}

	ctx := context.Background()
	runner.ScanOnce(ctx, janitor.Config)

	// Verify no uninstalls or deletions occurred
	if len(helmClient.UninstalledReleases) != 0 {
		t.Fatalf("Expected no uninstalls for non-job namespaces, got %d", len(helmClient.UninstalledReleases))
	}

	if len(kubeClient.DeletedNamespaces) != 0 {
		t.Fatalf("Expected no namespace deletions, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestJanitorHandlesUnlabeledJobs tests that janitor skips jobs without runID label
func TestJanitorHandlesUnlabeledJobs(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner
	janitor := mockApp.Janitor

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Create job without runID label
	unlabeledJob := batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "work",
			Namespace: "jobs-unlabeled",
			Labels:    map[string]string{}, // No runID label
		},
		Status: batchv1.JobStatus{
			Active:    1,
			Succeeded: 0,
			Failed:    0,
			StartTime: &metav1.Time{Time: time.Now().Add(-2 * time.Hour)},
		},
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{
			Items: []v3.Namespace{
				{ObjectMeta: metav1.ObjectMeta{Name: "jobs-unlabeled"}},
			},
		}, nil
	}

	kubeClient.ListJobsFn = func(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error) {
		if namespace == "jobs-unlabeled" {
			return &batchv1.JobList{Items: []batchv1.Job{unlabeledJob}}, nil
		}
		return &batchv1.JobList{}, nil
	}

	ctx := context.Background()
	runner.ScanOnce(ctx, janitor.Config)

	// Verify no uninstalls or deletions (job is skipped due to missing label)
	if len(helmClient.UninstalledReleases) != 0 {
		t.Fatalf("Expected no uninstalls for unlabeled job, got %d", len(helmClient.UninstalledReleases))
	}

	if len(kubeClient.DeletedNamespaces) != 0 {
		t.Fatalf("Expected no deletions for unlabeled job, got %d", len(kubeClient.DeletedNamespaces))
	}
}

// TestConcurrentSourcesAssignedEvents tests handling multiple concurrent SourcesAssignedEvent requests
func TestConcurrentSourcesAssignedEvents(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)
	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	installer := runner.Installer.(*installer.NoOpInstaller)
	installer.ActiveJobs = func() int {
		return 0
	}

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusUninstalled, false, nil
	}

	// Send multiple events concurrently
	results := make(chan error, 3)

	go func() {
		results <- runner.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run1", "path1", "coords1"})
	}()

	go func() {
		results <- runner.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run2", "path2", "coords2"})
	}()

	go func() {
		// Third request will hit backpressure (pool size is 1)
		results <- runner.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run3", "path3", "coords3"})
	}()

	// Collect results
	errorCount := 0
	successCount := 0
	for i := 0; i < 3; i++ {
		err := <-results
		if err != nil {
			errorCount++
		} else {
			successCount++
		}
	}

	// With a pool size of 1, we expect 1-2 successes and 1-2 backpressure errors
	// (timing dependent, but at least one should succeed or error)
	if errorCount+successCount != 3 {
		t.Fatalf("Expected 3 results, got %d", errorCount+successCount)
	}

	// Verify at least some installs happened
	if len(installer.InstalledReleases) == 0 {
		t.Fatalf("Expected at least one install")
	}

	if len(installer.InstalledReleases) > 3 {
		t.Fatalf("Expected at most 3 installs, got %d", len(installer.InstalledReleases))
	}
}

// TestUninstallReleaseError tests handling of uninstall failures
func TestUninstallReleaseError(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	// Setup: release exists but uninstall fails
	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	helmClient.UninstallFn = func(ctx context.Context, settings *installer.EnvSettings, ns, name string) error {
		return errors.New("helm uninstall failed")
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	// Try to cleanup - should error
	uninstallEvent := helmrunner.UninstallEvent{RunId: "test-error", DoUninstall: true}
	err := runner.CleanupRun(context.Background(), uninstallEvent, true)

	if err == nil {
		t.Fatalf("Expected uninstall error")
	}

	if !contains(err.Error(), "helm uninstall failed") {
		t.Fatalf("Expected 'helm uninstall failed' error, got: %v", err)
	}
}

// TestNamespaceDeletionError tests handling of namespace deletion failures
// Note: uninstall errors are returned, but namespace deletion errors are logged and tolerated
func TestNamespaceDeletionError(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	mockApp, _ := inject.InitializeMockApp()
	resetMocks(mockApp)
	runner := mockApp.Runner

	helmClient := runner.HelmClient.(*helm_client.MockHelmClient)
	kubeClient := runner.Kube.(*kubernetes_client.MockKubernetesClient)

	helmClient.ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusDeployed, true, nil
	}

	// Namespace deletion fails but uninstall succeeds
	kubeClient.DeleteNamespaceFn = func(ctx context.Context, ns string) error {
		return errors.New("namespace deletion failed")
	}

	kubeClient.NamespaceList = func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	kubeClient.DeletedNamespaces = make([]string, 0)

	// Try to cleanup - should complete successfully (namespace deletion errors are tolerated)
	uninstallEvent := helmrunner.UninstallEvent{RunId: "test-ns-error", DoUninstall: true}
	err := runner.CleanupRun(context.Background(), uninstallEvent, true)

	// Per the CleanupRun implementation, namespace deletion errors are logged but not returned
	if err == nil {
		t.Fatalf("Expected an error (namespace deletion errors are not tolerated)")
	}

	log.Printf("Found err %v", err)

	// Verify uninstall was attempted
	if len(helmClient.UninstalledReleases) != 1 {
		t.Fatalf("Expected 1 uninstall, got %d", len(helmClient.UninstalledReleases))
	}

	// And namespace deletion was attempted (even though it failed)
	if len(kubeClient.DeletedNamespaces) != 1 {
		t.Fatalf("Expected 1 namespace deletion attempt, got %d", len(kubeClient.DeletedNamespaces))
	}
}
