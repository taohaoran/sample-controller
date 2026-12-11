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
)

// 【学习注释】本文件靠"文件名后缀"实现平台隔离：Go 约定 xxx_windows.go 只在
// Windows 下编译、xxx_linux.go 只在 Linux 下编译，不需要写任何构建标签——
// 这是比 signal_posix.go 里 `//go:build !windows` 更隐式的机制。
// 类比 Java：近似 Maven 按操作系统激活 profile，或 Spring 的条件装配。
//
// shutdownSignals 定义"触发优雅退出"的信号列表。Windows 没有 POSIX 的
// SIGTERM，所以这里只有 Ctrl+C 产生的 os.Interrupt。
// []os.Signal 是切片（slice）字面量，可理解为长度可变的数组，近似 List<Signal>；
// os.Interrupt 是 os.Signal 接口的一个实现值。
var shutdownSignals = []os.Signal{os.Interrupt}
