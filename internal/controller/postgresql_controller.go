/*
Copyright 2025.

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

package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	scalingo "github.com/Scalingo/go-scalingo/v8"
	"github.com/Scalingo/scalingo-operator/api/v1alpha1"
	databasesv1alpha1 "github.com/Scalingo/scalingo-operator/api/v1alpha1"
)

const (
	dbIsRunningAnnotation = "databases.scalingo.com/db-is-running"

	availableCondition    = "Available"
	provisioningCondition = "Provisioning"

	pgFinalizerName = "databases.scalingo.com/PGFinalizer"
)

// PostgreSQLReconciler reconciles a PostgreSQL object
type PostgreSQLReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=databases.scalingo.com,resources=postgresqls,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=databases.scalingo.com,resources=postgresqls/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=databases.scalingo.com,resources=postgresqls/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the PostgreSQL object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.21.0/pkg/reconcile
func (r *PostgreSQLReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// Fetch the PostgreSQL instance
	var postgresql databasesv1alpha1.PostgreSQL
	err := r.Get(ctx, req.NamespacedName, &postgresql)
	if err != nil {
		// handle error, if it's not found, there's nothing to do
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !controllerutil.ContainsFinalizer(&postgresql, pgFinalizerName) {
		log.Info("Adding finalizer to PostgreSQL resource")
		controllerutil.AddFinalizer(&postgresql, pgFinalizerName)
		if err := r.Update(ctx, &postgresql); err != nil {
			return ctrl.Result{}, err
		}
	}

	log.Info("Running reconcile", "deletion_timestamp", postgresql.ObjectMeta.DeletionTimestamp)
	if !metav1.HasAnnotation(postgresql.ObjectMeta, dbIsRunningAnnotation) {
		// Initial state, the database is not yet running
		metav1.SetMetaDataAnnotation(&postgresql.ObjectMeta, dbIsRunningAnnotation, "false")
		meta.SetStatusCondition(&postgresql.Status.Conditions, metav1.Condition{
			Type:    availableCondition,
			Status:  metav1.ConditionFalse,
			Reason:  "DatabaseNotProvisioned",
			Message: "The PostgreSQL database is not yet provisioned on Scalingo.",
		})
		meta.SetStatusCondition(&postgresql.Status.Conditions, metav1.Condition{
			Type:    provisioningCondition,
			Status:  metav1.ConditionFalse,
			Reason:  "DatabaseNotProvisioned",
			Message: "The PostgreSQL database is not yet provisioned on Scalingo.",
		})

		if err := r.Update(ctx, &postgresql); err != nil {
			return ctrl.Result{}, err
		}
	}
	scalingoClient, err := r.getScalingoClient(ctx, postgresql, req.Namespace)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("get scalingo client: %w", err)
	}

	if !postgresql.ObjectMeta.DeletionTimestamp.IsZero() {
		log.Info("PostgreSQL resource is being deleted, cleaning up Scalingo resources")
		err := r.deleteResources(ctx, scalingoClient, &postgresql)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("delete resources: %w", err)
		}
		return ctrl.Result{}, nil
	}

	if metav1.HasAnnotation(postgresql.ObjectMeta, dbIsRunningAnnotation) && postgresql.Annotations[dbIsRunningAnnotation] == "true" {
		log.Info("Database is already running, nothing to do")
		return ctrl.Result{}, nil
	}

	result, err := r.provisionResources(ctx, scalingoClient, &postgresql)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("provision resources: %w", err)
	}
	if result != nil {
		return *result, nil
	}

	log.Info("Reconciliation complete, PostgreSQL database is ready", "databaseID", postgresql.Status.ScalingoDatabaseID, "appID", postgresql.Status.ScalingoAppID)

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *PostgreSQLReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&databasesv1alpha1.PostgreSQL{}).
		Named("postgresql").
		Complete(r)
}

func (r *PostgreSQLReconciler) getScalingoClient(ctx context.Context, pg v1alpha1.PostgreSQL, namespace string) (scalingo.API, error) {
	authSecret := &corev1.Secret{}
	err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: pg.Spec.AuthSecret.Name}, authSecret)
	if err != nil {
		return nil, fmt.Errorf("get auth secret: %w", err)
	}

	token := string(authSecret.Data[pg.Spec.AuthSecret.Key])
	config := scalingo.ClientConfig{
		APIToken: token,
	}

	if pg.Spec.Region != "" {
		config.Region = pg.Spec.Region
	}

	client, err := scalingo.New(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create scalingo client: %w", err)
	}

	return client, nil
}

func (r *PostgreSQLReconciler) getAddonProviderID(ctx context.Context, client scalingo.API, name string) (string, error) {
	addons, err := client.AddonProvidersList(ctx)
	if err != nil {
		return "", fmt.Errorf("list addon providers: %w", err)
	}

	for _, addon := range addons {
		if strings.EqualFold(addon.Name, name) || strings.EqualFold(addon.ID, name) {
			return addon.ID, nil
		}
	}

	return "", fmt.Errorf("addon provider not found: %s", name)
}

func (r *PostgreSQLReconciler) getDatabaseURL(ctx context.Context, client scalingo.API, appID string) (string, error) {
	vars, err := client.VariablesList(ctx, appID)
	if err != nil {
		return "", fmt.Errorf("list app variables: %w", err)
	}

	for _, v := range vars {
		if v.Name == "SCALINGO_POSTGRESQL_URL" {
			return v.Value, nil
		}
	}
	return "", fmt.Errorf("SCALINGO_POSTGRESQL_URL variable not found")
}

func (r *PostgreSQLReconciler) getPlanID(ctx context.Context, client scalingo.API, addonProviderID, planName string) (string, error) {
	plans, err := client.AddonProviderPlansList(ctx, addonProviderID)
	if err != nil {
		return "", fmt.Errorf("list plans: %w", err)
	}

	for _, plan := range plans {
		if strings.EqualFold(plan.Name, planName) || strings.EqualFold(plan.DisplayName, planName) {
			return plan.ID, nil
		}
	}

	return "", fmt.Errorf("plan not found: %s", planName)

}

func (r *PostgreSQLReconciler) deleteResources(ctx context.Context, scalingoClient scalingo.API, postgresql *v1alpha1.PostgreSQL) error {
	err := scalingoClient.AppsDestroy(ctx, postgresql.Status.ScalingoAppID, postgresql.Spec.Name)
	if err != nil {
		return fmt.Errorf("destroy scalingo app: %w", err)
	}

	controllerutil.RemoveFinalizer(postgresql, pgFinalizerName)
	err = r.Update(ctx, postgresql)
	if err != nil {
		return fmt.Errorf("remove finalizer: %w", err)
	}

	return nil
}

func (r *PostgreSQLReconciler) provisionResources(ctx context.Context, scalingoClient scalingo.API, postgresql *v1alpha1.PostgreSQL) (*ctrl.Result, error) {
	if postgresql.Status.ScalingoAppID == "" {
		err := r.provisionApp(ctx, scalingoClient, postgresql)
		if err != nil {
			return nil, fmt.Errorf("provision app: %w", err)
		}
	}

	if postgresql.Status.ScalingoDatabaseID == "" {
		err := r.provisionDatabase(ctx, scalingoClient, postgresql)
		if err != nil {
			return nil, fmt.Errorf("provision database: %w", err)
		}
	}

	requeue, err := r.waitAddonRunning(ctx, scalingoClient, postgresql)
	if err != nil {
		return nil, fmt.Errorf("wait addon running: %w", err)
	}
	if requeue {
		return &ctrl.Result{
			RequeueAfter: 10 * time.Second,
		}, nil
	}

	err = r.createOrUpdateSecrets(ctx, scalingoClient, postgresql)
	if err != nil {
		return nil, fmt.Errorf("create or update secrets: %w", err)
	}

	return nil, nil
}

func (r *PostgreSQLReconciler) provisionApp(ctx context.Context, scalingoClient scalingo.API, postgresql *v1alpha1.PostgreSQL) error {
	log := logf.FromContext(ctx)
	appsOpts := scalingo.AppsCreateOpts{
		Name: postgresql.Spec.Name,
	}
	if postgresql.Spec.ProjectID != "" {
		appsOpts.ProjectID = postgresql.Spec.ProjectID
	}

	app, err := scalingoClient.AppsCreate(ctx, appsOpts)
	if err != nil {
		return fmt.Errorf("create scalingo app: %w", err)
	}
	log.Info("Scalingo app created", "appID", app.ID)
	postgresql.Status.ScalingoAppID = app.ID
	err = r.Status().Update(ctx, postgresql)
	if err != nil {
		return fmt.Errorf("update postgresql status with app id: %w", err)
	}

	return nil
}

func (r *PostgreSQLReconciler) provisionDatabase(ctx context.Context, scalingoClient scalingo.API, postgresql *v1alpha1.PostgreSQL) error {
	log := logf.FromContext(ctx)
	log.Info("Provisioning PostgreSQL addon on Scalingo")
	addonProviderID, err := r.getAddonProviderID(ctx, scalingoClient, "postgresql")
	if err != nil {
		return fmt.Errorf("get postgresql addon provider id: %w", err)
	}

	planID, err := r.getPlanID(ctx, scalingoClient, addonProviderID, postgresql.Spec.Plan)
	if err != nil {
		return fmt.Errorf("get postgresql plan id: %w", err)
	}

	log.Info("Found PostgreSQL addon provider", "addonProviderID", addonProviderID)

	addonOpts := scalingo.AddonProvisionParams{
		PlanID:          planID,
		AddonProviderID: addonProviderID,
	}
	log.Info("Provisioning PostgreSQL addon", "addonOpts", addonOpts)

	addon, err := scalingoClient.AddonProvision(ctx, postgresql.Status.ScalingoAppID, addonOpts)
	if err != nil {
		return fmt.Errorf("provision postgresql addon: %w", err)
	}
	postgresql.Status.ScalingoDatabaseID = addon.Addon.ID
	err = r.Status().Update(ctx, postgresql)
	if err != nil {
		return fmt.Errorf("update postgresql status with database id: %w", err)
	}
	return nil
}

func (r *PostgreSQLReconciler) waitAddonRunning(ctx context.Context, scalingoClient scalingo.API, postgresql *v1alpha1.PostgreSQL) (bool, error) {
	log := logf.FromContext(ctx)
	log.Info("Checking PostgreSQL addon status on Scalingo")
	addon, err := scalingoClient.DatabaseShow(ctx, postgresql.Status.ScalingoAppID, postgresql.Status.ScalingoDatabaseID)
	if err != nil {
		return false, fmt.Errorf("get postgresql addon: %w", err)
	}

	if addon.Status == scalingo.DatabaseStatus(scalingo.AddonStatusProvisioning) {
		meta.SetStatusCondition(&postgresql.Status.Conditions, metav1.Condition{
			Type:    provisioningCondition,
			Status:  metav1.ConditionTrue,
			Reason:  "DatabaseProvisioning",
			Message: "The PostgreSQL database is being provisioned on Scalingo.",
		})

		err = r.Status().Update(ctx, postgresql)
		if err != nil {
			return false, fmt.Errorf("update postgresql status: %w", err)
		}
	}

	if addon.Status == scalingo.DatabaseStatus(scalingo.AddonStatusRunning) && postgresql.Annotations[dbIsRunningAnnotation] != "true" {
		log.Info("PostgreSQL database is running on Scalingo, marking as available")
		metav1.SetMetaDataAnnotation(&postgresql.ObjectMeta, dbIsRunningAnnotation, "true")
		meta.SetStatusCondition(&postgresql.Status.Conditions, metav1.Condition{
			Type:    availableCondition,
			Status:  metav1.ConditionTrue,
			Reason:  "DatabaseAvailable",
			Message: "The PostgreSQL database is available on Scalingo.",
		})
		meta.SetStatusCondition(&postgresql.Status.Conditions, metav1.Condition{
			Type:    provisioningCondition,
			Status:  metav1.ConditionFalse,
			Reason:  "DatabaseProvisioned",
			Message: "The PostgreSQL database is provisioned on Scalingo.",
		})

		err = r.Status().Update(ctx, postgresql)
		if err != nil {
			return false, fmt.Errorf("update postgresql status: %w", err)
		}
	}

	log.Info("PostgreSQL addon status", "status", addon.Status)

	if addon.Status != scalingo.DatabaseStatus(scalingo.AddonStatusRunning) {
		log.Info("PostgreSQL database is not yet running on Scalingo, requeuing")
		return true, nil
	}

	return false, nil
}

func (r *PostgreSQLReconciler) createOrUpdateSecrets(ctx context.Context, scalingoClient scalingo.API, postgresql *v1alpha1.PostgreSQL) error {
	log := logf.FromContext(ctx)

	log.Info("Fetching database URL from Scalingo")
	url, err := r.getDatabaseURL(ctx, scalingoClient, postgresql.Status.ScalingoAppID)
	if err != nil {
		return fmt.Errorf("get database url: %w", err)
	}

	// Set the database URL in a secret
	prefix := "SCALINGO_POSTGRESQL_"
	if postgresql.Spec.ConnInfoSecretTarget.Prefix != "" {
		prefix = postgresql.Spec.ConnInfoSecretTarget.Prefix
	}

	namespace := postgresql.Namespace
	if postgresql.Spec.ConnInfoSecretTarget.Namespace != "" {
		namespace = postgresql.Spec.ConnInfoSecretTarget.Namespace
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      postgresql.Spec.ConnInfoSecretTarget.Name,
			Namespace: namespace,
		},
	}

	log.Info("Creating or updating secret with database URL", "secretName", secret.Name, "namespace", secret.Namespace)
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, secret, func() error {
		if secret.Data == nil {
			secret.Data = make(map[string][]byte)
		}

		secret.Data[prefix+"URL"] = []byte(url)

		err := controllerutil.SetControllerReference(postgresql, secret, r.Scheme)
		if err != nil {
			return fmt.Errorf("set controller reference on secret: %w", err)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("create or update secret: %w", err)
	}

	return nil
}
