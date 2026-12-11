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

// 【学习注释】main.go —— 程序入口。Go 的可执行程序必须有一个 package main
// 和一个 func main()，相当于 Java 的 public class Main { public static void main(String[] args) }。
// 区别：Go 不需要把函数包在类里；package 就是命名空间 + 编译单元。
package main

import (
	// Java 用 import com.foo.* 通配引包；Go 每个包写一行，未使用的 import 是
	// 编译错误（Java 只是 IDE 灰色提示）。可给包起别名（如 kubeinformers）解决重名。
	"flag"
	"time"

	kubeinformers "k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/klog/v2"
	"k8s.io/sample-controller/pkg/signals"
	// Uncomment the following line to load the gcp plugin (only required to authenticate against GKE clusters).
	// _ "k8s.io/client-go/plugin/pkg/client/auth/gcp"

	clientset "k8s.io/sample-controller/pkg/generated/clientset/versioned"
	informers "k8s.io/sample-controller/pkg/generated/informers/externalversions"
)

// 【学习注释】包级变量，相当于 Java 的 private static String 字段。
// 小写开头 = 包外不可见（Go 没有 private 关键字，用首字母大小写控制可见性：
// 大写 = 导出/public，小写 = 包私有）。
// 声明时不赋初值则自动为"零值"（string 的零值是 ""，类似 Java 默认值但不是 null）。
var (
	masterURL  string
	kubeconfig string
)

func main() {
	// 把 klog 的日志参数注册进标准 flag 系统（nil 表示注册到默认的 flag 集），
	// 这样命令行传 -v=4 之类的日志开关才能生效。
	klog.InitFlags(nil)
	// 解析命令行参数（对应 Java 的 Apache Commons CLI / picocli）。
	flag.Parse()

	// set up signals so we handle the shutdown signal gracefully
	// 注册 SIGTERM/SIGINT 处理并拿到可取消的 ctx：之后所有组件都监听这个 ctx，
	// 收到退出信号时整个进程"优雅停机"。
	ctx := signals.SetupSignalHandler()
	// 从 ctx 取出绑定的 logger：日志器随 ctx 传递，类似 MDC/ThreadLocal，但靠显式传参。
	logger := klog.FromContext(ctx)

	// 构建访问 kube-apiserver 的 REST 配置（地址、证书、token）。
	// Go 没有 try/catch：错误是普通返回值，惯用 `if err != nil` 逐层检查，
	// 相当于把 Java 的受检异常显式写在每一层调用处。
	cfg, err := clientcmd.BuildConfigFromFlags(masterURL, kubeconfig)
	if err != nil {
		logger.Error(err, "Error building kubeconfig")
		// 刷掉日志缓冲后以退出码 1 退出，近似 System.exit(1)。
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	// kubeClient：操作内置资源（Deployment 等）的客户端，返回接口 kubernetes.Interface
	//（面向接口编程，测试时可塞 fake 实现——见 controller_test.go）。
	kubeClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		logger.Error(err, "Error building kubernetes clientset")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	// exampleClient：操作自定义资源 Foo 的客户端（code-generator 生成的类型化 clientset）。
	exampleClient, err := clientset.NewForConfig(cfg)
	if err != nil {
		logger.Error(err, "Error building kubernetes clientset")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}

	// 创建两个 SharedInformerFactory。informer = "本地只读缓存 + watch 增量同步"：
	// 控制器读缓存而不是每次都调 API（类比：本地 Caffeine 缓存 + 推送刷新）。
	// time.Second*30 是 resync 周期（类型 time.Duration，近似 java.time.Duration）；
	// "Shared"指同一种资源的 informer 在多个消费者间共享同一份缓存。
	kubeInformerFactory := kubeinformers.NewSharedInformerFactory(kubeClient, time.Second*30)
	exampleInformerFactory := informers.NewSharedInformerFactory(exampleClient, time.Second*30)

	// 组装控制器：传入两个 client 和两个 informer（Deployment 与 Foo）。
	// 链式调用 factory.Apps().V1().Deployments() 逐级缩小资源范围，
	// 类似 builder 模式，也类似 REST 路径 /apis/apps/v1/deployments。
	controller := NewController(ctx, kubeClient, exampleClient,
		kubeInformerFactory.Apps().V1().Deployments(),
		exampleInformerFactory.Samplecontroller().V1alpha1().Foos())

	// notice that there is no need to run Start methods in a separate goroutine. (i.e. go kubeInformerFactory.Start(ctx.done())
	// Start method is non-blocking and runs all registered informers in a dedicated goroutine.
	// 启动 informer：非阻塞，内部自己起 goroutine 去同步缓存。
	kubeInformerFactory.StartWithContext(ctx)
	exampleInformerFactory.StartWithContext(ctx)

	// Run 会一直阻塞到 ctx 被取消（收到退出信号）；2 是 worker（goroutine）数量。
	if err = controller.Run(ctx, 2); err != nil {
		logger.Error(err, "Error running controller")
		klog.FlushAndExit(klog.ExitFlushTimeout, 1)
	}
}

// init() 是 Go 的特殊函数：在 main() 之前自动执行（每个包可有多个，按依赖顺序
// 执行），近似 Java 的 static {} 静态初始化块。
// &kubeconfig 取变量地址传入：flag 包解析到 -kubeconfig=xxx 后把值写进这个地址
// （Go 用显式传指针实现"出参"，类似 Java 传一个可变容器对象）。
func init() {
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to a kubeconfig. Only required if out-of-cluster.")
	flag.StringVar(&masterURL, "master", "", "The address of the Kubernetes API server. Overrides any value in kubeconfig. Only required if out-of-cluster.")
}
