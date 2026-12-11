/*
Copyright 2017 The Kubernetes Authors.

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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// Foo is a specification for a Foo resource
// 【学习注释】Foo 是本示例自定义的 CRD（Custom Resource Definition）资源类型：
// 类比 Spring 里定义的领域实体，但它会注册进 kube-apiserver、持久化到 etcd，
// 并能被 kubectl 直接增删改查。上面的 +genclient / +k8s:deepcopy-gen 标记
// 就是让生成器为它产出客户端和 DeepCopy 方法（见 doc.go 的说明）。
type Foo struct {
	// 下面两行是"内嵌"（embedding）：只写类型名、不写字段名。
	// 效果近似 Java 的 extends（能直接用到父类型的字段和方法，如 foo.Kind、foo.Name），
	// 但本质是组合，这种字段访问叫"字段提升"（promotion）。
	// 尾部反引号字符串 `json:"..."` 是 struct tag（结构体标签），作用类似
	// Jackson 的 @JsonProperty 注解：告诉 JSON 序列化器该字段叫什么、何时省略。
	metav1.TypeMeta   `json:""`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec = 用户声明的期望状态（desired state）；Status = 控制器观测回写的实际状态。
	// 这是所有 K8s 资源的通用约定（类比 CQRS 的写模型/读模型分离）。
	Spec   FooSpec   `json:"spec"`
	Status FooStatus `json:"status"`
}

// FooSpec is the spec for a Foo resource
type FooSpec struct {
	// string 是不可变字符串，近似 Java 的 String。
	// *int32 是"指向 int32 的指针"——Replicas 用指针是因为 Go 的 int32 零值是 0，
	// 无法区分"用户没填"和"用户填了 0"；用指针后"没填"= nil，
	// 这与 Java 用 Integer 可为 null 表达"缺省"是同一思路。
	// 注意：controller.go 里会出现 *foo.Spec.Replicas 这样的"解引用"取值。
	DeploymentName string `json:"deploymentName"`
	Replicas       *int32 `json:"replicas"`
}

// FooStatus is the status for a Foo resource
type FooStatus struct {
	AvailableReplicas int32 `json:"availableReplicas"`
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// FooList is a list of Foo resources
// 【学习注释】FooList 是"列表接口"的固定包装结构，GET /apis/samplecontroller.k8s.io/
// v1alpha1/namespaces/default/foos 返回的就是它，
// 类比 Java 里的 {items: [...], metadata: {...}} 分页响应 DTO。
type FooList struct {
	metav1.TypeMeta `json:""`
	metav1.ListMeta `json:"metadata,omitempty"`

	// []Foo 是元素类型为 Foo 的切片，近似 Java 的 List<Foo>。
	Items []Foo `json:"items"`
}
