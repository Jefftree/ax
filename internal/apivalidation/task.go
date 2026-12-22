// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package apivalidation

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"go.yaml.in/yaml/v4"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// SetupActorPrefix prefixes temporary Workspace setup actor names so the
// runner control server routes their claims and events to the workspace setup
// handler rather than looking up a Task row. Task names may not start with
// this prefix because a Task's Substrate actor is named after metadata.name.
const SetupActorPrefix = "ax-ws-setup-"

func ValidateCreateTaskRequest(ctx context.Context, req *v1alpha1.CreateTaskRequest) field.ErrorList {
	// Call the generated validation.
	op := operation.Operation{Type: operation.Create}
	return Validate_CreateTaskRequest(ctx, op, nil, req, nil)
}

func ValidateListTasksRequest(ctx context.Context, req *v1alpha1.ListTasksRequest) field.ErrorList {
	// Call the generated validation.
	op := operation.Operation{Type: operation.Create}
	return Validate_ListTasksRequest(ctx, op, nil, req, nil)
}

// ValidateCustom_CreateTaskRequest_Task holds the rules that span more than
// one field of a task.
func ValidateCustom_CreateTaskRequest_Task(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *v1alpha1.Task) field.ErrorList {
	var errs field.ErrorList
	if name := value.GetMetadata().GetName(); strings.HasPrefix(name, SetupActorPrefix) {
		errs = append(errs, field.Invalid(fldPath.Child("metadata", "name"), name, fmt.Sprintf("prefix %q is reserved for workspace setup actors", SetupActorPrefix)))
	}
	// A task without a profile uses its Workspace's, which the API server
	// checks against the stored Workspace.
	if spec := value.GetSpec(); !ProfileNamesImage(spec.GetProfile()) && spec.GetWorkspace() == nil {
		errs = append(errs, field.Required(fldPath.Child("spec", "profile"), "must set image or ate_template.name unless spec.workspace names a Workspace with a profile"))
	}
	// The whole task, encoded as YAML, must fit within MaxTaskYAMLSize so it
	// stays well inside the runner's 4 MiB HTTP push limit (along with
	// server-assigned fields and any bound Workspace) and gRPC's 4 MiB default
	// message limit.
	if data, err := yaml.Marshal(value); err != nil {
		errs = append(errs, field.Invalid(fldPath, field.OmitValueType{}, fmt.Sprintf("encoding task: %v", err)))
	} else if len(data) > MaxTaskYAMLSize {
		errs = append(errs, field.TooLong(fldPath, nil, MaxTaskYAMLSize))
	}
	return errs
}

// MaxTaskYAMLSize is the largest a task may be once encoded as YAML (1 MiB,
// matching AgentService's input limit). The runner receives the task over HTTP
// with a 4 MiB body limit that also carries server-assigned fields and any
// bound Workspace, and gRPC defaults to a 4 MiB message limit. 1 MiB leaves
// ample headroom for both.
const MaxTaskYAMLSize = 1 << 20

// ValidateCustom_TaskSpec_Config checks that spec.config is JSON-encodable.
// The config is otherwise opaque: its schema belongs to the runner, and AX
// does not interpret it. Its size is bounded as part of the whole task by
// MaxTaskYAMLSize.
func ValidateCustom_TaskSpec_Config(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *structpb.Struct) field.ErrorList {
	if _, err := protojson.Marshal(value); err != nil {
		return field.ErrorList{field.Invalid(fldPath, field.OmitValueType{}, err.Error())}
	}
	return nil
}
