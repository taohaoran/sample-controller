//go:build tools

/*
Copyright 2019 The Kubernetes Authors.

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

// This package imports things required by build scripts, to force `go mod` to see them as dependencies

// 【学习注释】hack/tools.go 是 Go 依赖管理的惯用技巧，类比 Maven 在 pom.xml 里
// 显式声明"构建期工具"依赖：
//
//  1. 首行 `//go:build tools` 是构建标签（build tag）：普通构建（go build ./...）
//     会跳过本文件，只有显式 `go build -tags tools` 才编译它——所以它不影响产物。
//  2. 下面的 `import _ "k8s.io/code-generator"` 是"空白导入"：Java 中未使用的 import
//     只是 IDE 灰色警告，Go 中是编译错误（imported and not used）；想"只引入不调用"
//     必须用 _ 别名。它的作用是执行包的 init() 并让 go mod 把 code-generator
//     记为依赖，防止 `go mod tidy` 把没人 import 的它清掉。
package tools

import _ "k8s.io/code-generator"
