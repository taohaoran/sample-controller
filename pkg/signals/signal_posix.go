//go:build !windows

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

package signals

import (
	"os"
	"syscall"
)

// 【学习注释】首行 `//go:build !windows` 是构建标签：`!` 表示"非"，即除 Windows
// 之外的所有平台（Linux/macOS 等）编译本文件，Windows 平台则编译 signal_windows.go。
// 两个文件声明了同名变量 shutdownSignals，但永远不会同时参与编译——
// Go 用这种机制实现"按平台拆分实现"，类比 Java：同一接口在不同 OS 下
// 用 Maven profile 挂不同的实现 jar。
//
// []os.Signal{...} 是切片（slice）字面量，近似 List<Signal>；
// os.Interrupt 对应 Ctrl+C（SIGINT），syscall.SIGTERM 对应 kill 命令
// 默认发送的标准终止信号。
var shutdownSignals = []os.Signal{os.Interrupt, syscall.SIGTERM}
