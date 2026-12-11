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

// +k8s:deepcopy-gen=package
// +k8s:openapi-gen=true
// +groupName=samplecontroller.k8s.io
// +k8s:openapi-model-package=io.k8s.sample-controller.pkg.apis.samplecontroller.v1alpha1

// 【学习注释】doc.go 是 Go 社区的惯例文件名：一个只放"包级文档注释"的文件，
// 作用等同于 Java 的 package-info.java（包级 Javadoc 的宿主）。
//
// 上面几行 `// +xxx` 形式的注释不是普通注释，而是 Kubernetes 代码生成器
// （code-generator）读取的"标记"（marker comment），作用类似 Java 的注解：
//
//   - +k8s:deepcopy-gen=package  : 为本包所有类型生成 DeepCopy() 方法
//     （产物是同目录的 zz_generated.deepcopy.go）
//   - +k8s:openapi-gen=true      : 为本包类型生成 OpenAPI schema
//   - +groupName=samplecontroller.k8s.io : 声明本包对应的 API group，
//     相当于 REST 顶级路径 /apis/samplecontroller.k8s.io
//
// 与 Java 注解的最大区别：这些标记只在运行代码生成器时被外部工具扫描，
// 编译器不解析它们，运行期也没有任何反射元数据。

// Package v1alpha1 is the v1alpha1 version of the API.
package v1alpha1
