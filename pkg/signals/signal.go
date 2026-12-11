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
	"context"
	"os"
	"os/signal"
)

// 【学习注释】包级变量（近似 Java 的 static 字段）。make(chan struct{}) 创建
// 元素类型为 struct{}（空结构体，不占内存）的 channel（通道）。
// channel 本用于 goroutine 间传数据（类似 Java 的 BlockingQueue），
// 这里只当"一次性开关"用：close() 会向所有接收者广播"已关闭"状态。
// SetupSignalHandler 开头 close 它：第二次调用会对已关闭的 channel 再 close
// 而 panic——以此保证全进程只注册一次信号处理（Go 式单例保护）。
var onlyOneSignalHandler = make(chan struct{})

// SetupSignalHandler registered for SIGTERM and SIGINT. A context is returned
// which is cancelled on one of these signals. If a second signal is caught,
// the program is terminated with exit code 1.
func SetupSignalHandler() context.Context {
	close(onlyOneSignalHandler) // panics when called twice

	// 第二个参数 2 是通道缓冲区大小（近似 new ArrayBlockingQueue<Signal>(2)）：
	// 缓冲 2 保证连续两个信号都能被接收，不依赖接收方及时取走。
	c := make(chan os.Signal, 2)
	// WithCancel 返回两个值：ctx 和 cancel 函数。Go 函数支持多返回值
	//（Java 只能返回一个对象，或用 Pair/记录类包装）。
	// := 是"声明并赋值"简写，类型自动推断，近似 Java 10 的 var。
	// ctx 是"上下文"：像一根贯穿调用链的取消开关，近似 Thread.interrupt 标志，
	// 但能跨 goroutine 树传递。
	ctx, cancel := context.WithCancel(context.Background())
	// 把 shutdownSignals 里的信号注册到通道 c。`...` 把切片展开成可变参数
	// 逐个传入，近似 Java 调用 notify(c, sig1, sig2)。
	signal.Notify(c, shutdownSignals...)
	// go 关键字启动一个 goroutine（Go 的轻量级线程，近似 Java 的虚拟线程/Thread），
	// 后面直接跟匿名函数（近似 lambda）。go 不会等待它结束，立即往下执行。
	go func() {
		// 阻塞等待第一个信号，近似 queue.take()；收到后向下执行。
		<-c
		// 第一个信号：取消 ctx → main 及所有下游组件开始优雅退出。
		cancel()
		// 再阻塞等待第二个信号。
		<-c
		os.Exit(1) // second signal. Exit directly.
		// 第二个信号 = 用户等不及了：立即退出进程（exit code 1 = 异常退出），
		// 近似 System.exit(1)。注意 os.Exit 不会执行任何 defer（Go 版 finally）。
	}()

	// 把 ctx 交给调用方（main.go），整条调用链都通过它感知"该退出了"。
	return ctx
}
