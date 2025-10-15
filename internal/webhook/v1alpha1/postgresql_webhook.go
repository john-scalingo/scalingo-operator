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

package v1alpha1

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	databasesv1alpha1 "github.com/Scalingo/scalingo-operator/api/v1alpha1"
)

// nolint:unused
// log is for logging in this package.
var postgresqllog = logf.Log.WithName("postgresql-resource")

// SetupPostgreSQLWebhookWithManager registers the webhook for PostgreSQL in the manager.
func SetupPostgreSQLWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr).For(&databasesv1alpha1.PostgreSQL{}).
		WithValidator(&PostgreSQLCustomValidator{}).
		WithDefaulter(&PostgreSQLCustomDefaulter{}).
		Complete()
}

// TODO(user): EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!

// +kubebuilder:webhook:path=/mutate-databases-scalingo-com-v1alpha1-postgresql,mutating=true,failurePolicy=fail,sideEffects=None,groups=databases.scalingo.com,resources=postgresqls,verbs=create;update,versions=v1alpha1,name=mpostgresql-v1alpha1.kb.io,admissionReviewVersions=v1

// PostgreSQLCustomDefaulter struct is responsible for setting default values on the custom resource of the
// Kind PostgreSQL when those are created or updated.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as it is used only for temporary operations and does not need to be deeply copied.
type PostgreSQLCustomDefaulter struct {
	// TODO(user): Add more fields as needed for defaulting
}

var _ webhook.CustomDefaulter = &PostgreSQLCustomDefaulter{}

// Default implements webhook.CustomDefaulter so a webhook will be registered for the Kind PostgreSQL.
func (d *PostgreSQLCustomDefaulter) Default(_ context.Context, obj runtime.Object) error {
	postgresql, ok := obj.(*databasesv1alpha1.PostgreSQL)

	if !ok {
		return fmt.Errorf("expected an PostgreSQL object but got %T", obj)
	}
	postgresqllog.Info("Defaulting for PostgreSQL", "name", postgresql.GetName())

	// TODO(user): fill in your defaulting logic.

	return nil
}

// TODO(user): change verbs to "verbs=create;update;delete" if you want to enable deletion validation.
// NOTE: The 'path' attribute must follow a specific pattern and should not be modified directly here.
// Modifying the path for an invalid path can cause API server errors; failing to locate the webhook.
// +kubebuilder:webhook:path=/validate-databases-scalingo-com-v1alpha1-postgresql,mutating=false,failurePolicy=fail,sideEffects=None,groups=databases.scalingo.com,resources=postgresqls,verbs=create;update,versions=v1alpha1,name=vpostgresql-v1alpha1.kb.io,admissionReviewVersions=v1

// PostgreSQLCustomValidator struct is responsible for validating the PostgreSQL resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
type PostgreSQLCustomValidator struct {
	// TODO(user): Add more fields as needed for validation
}

var _ webhook.CustomValidator = &PostgreSQLCustomValidator{}

// ValidateCreate implements webhook.CustomValidator so a webhook will be registered for the type PostgreSQL.
func (v *PostgreSQLCustomValidator) ValidateCreate(_ context.Context, obj runtime.Object) (admission.Warnings, error) {
	postgresql, ok := obj.(*databasesv1alpha1.PostgreSQL)
	if !ok {
		return nil, fmt.Errorf("expected a PostgreSQL object but got %T", obj)
	}
	postgresqllog.Info("Validation for PostgreSQL upon creation", "name", postgresql.GetName())

	// TODO(user): fill in your validation logic upon object creation.

	return nil, nil
}

// ValidateUpdate implements webhook.CustomValidator so a webhook will be registered for the type PostgreSQL.
func (v *PostgreSQLCustomValidator) ValidateUpdate(_ context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	postgresql, ok := newObj.(*databasesv1alpha1.PostgreSQL)
	if !ok {
		return nil, fmt.Errorf("expected a PostgreSQL object for the newObj but got %T", newObj)
	}
	postgresqllog.Info("Validation for PostgreSQL upon update", "name", postgresql.GetName())

	// TODO(user): fill in your validation logic upon object update.

	return nil, nil
}

// ValidateDelete implements webhook.CustomValidator so a webhook will be registered for the type PostgreSQL.
func (v *PostgreSQLCustomValidator) ValidateDelete(ctx context.Context, obj runtime.Object) (admission.Warnings, error) {
	postgresql, ok := obj.(*databasesv1alpha1.PostgreSQL)
	if !ok {
		return nil, fmt.Errorf("expected a PostgreSQL object but got %T", obj)
	}
	postgresqllog.Info("Validation for PostgreSQL upon deletion", "name", postgresql.GetName())

	// TODO(user): fill in your validation logic upon object deletion.

	return nil, nil
}
