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

// 【学习注释】controller.go —— 本示例的灵魂文件，实现了一个标准 Kubernetes 控制器
// （controller pattern）。核心闭环：
//
//	Informer 监听资源变化 → 事件入队(workqueue) → worker 取出 key →
//	syncHandler 调谐(实际状态向期望状态收敛) → 写回 Status → 记录 Event
//
// 类比 Java：一个常驻后台的消费者线程池 + 本地缓存 + 状态收敛服务。
package main

import (
	// 导入别名：appsv1、corev1、metav1 等是"包名缩写"，简化长路径包的引用，
	// 类似 Java 的 import ...（Java 没有别名语法，只能靠全限定名）。
	"context"
	"fmt"
	"time"

	"golang.org/x/time/rate"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	appsinformers "k8s.io/client-go/informers/apps/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	appslisters "k8s.io/client-go/listers/apps/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	samplev1alpha1 "k8s.io/sample-controller/pkg/apis/samplecontroller/v1alpha1"
	clientset "k8s.io/sample-controller/pkg/generated/clientset/versioned"
	samplescheme "k8s.io/sample-controller/pkg/generated/clientset/versioned/scheme"
	informers "k8s.io/sample-controller/pkg/generated/informers/externalversions/samplecontroller/v1alpha1"
	listers "k8s.io/sample-controller/pkg/generated/listers/samplecontroller/v1alpha1"
)

// 【学习注释】const 常量：编译期确定，近似 Java 的 static final String。
// 注意命名：小写开头 → 只能在本包内使用（Go 靠首字母大小写控制可见性）。
const controllerAgentName = "sample-controller"

// 【学习注释】用括号把多个常量分组声明，近似 Java 里一组 static final String 常量。
// 它们是下面记录 Kubernetes Event 时用的 reason（类型码）和 message（文案模板）。
const (
	// SuccessSynced is used as part of the Event 'reason' when a Foo is synced
	SuccessSynced = "Synced"
	// ErrResourceExists is used as part of the Event 'reason' when a Foo fails
	// to sync due to a Deployment of the same name already existing.
	ErrResourceExists = "ErrResourceExists"

	// MessageResourceExists is the message used for Events when a resource
	// fails to sync due to a Deployment already existing
	MessageResourceExists = "Resource %q already exists and is not managed by Foo"
	// MessageResourceSynced is the message used for an Event fired when a Foo
	// is synced successfully
	MessageResourceSynced = "Foo synced successfully"
	// FieldManager distinguishes this controller from other things writing to API objects
	FieldManager = controllerAgentName
)

// Controller is the controller implementation for Foo resources
// 【学习注释】Go 的 struct 近似 Java 的 class：只有字段声明，没有继承层级；
// 首字母大写 → 其他包可见（public）。Go 没有 class/extends，用"组合"代替"继承"。
type Controller struct {
	// kubeclientset is a standard kubernetes clientset
	// 字段类型是接口而非具体实现——依赖抽象，测试时可替换为 fake（见 controller_test.go）。
	// 类比 Java：private KubernetesClient client;（声明为接口类型）。
	kubeclientset kubernetes.Interface
	// sampleclientset is a clientset for our own API group
	sampleclientset clientset.Interface

	// Lister：对本地缓存的只读查询接口（读缓存、不调 API，性能极高）。
	// deploymentsSynced/foosSynced 存的是 HasSynced 函数本身（方法值），
	// 用于判断"缓存是否完成首次全量同步"。Go 里函数是一等公民，
	// 可像对象一样存字段/传参，近似 Java 的方法引用 obj::hasSynced。
	deploymentsLister appslisters.DeploymentLister
	deploymentsSynced cache.InformerSynced
	foosLister        listers.FooLister
	foosSynced        cache.InformerSynced

	// workqueue is a rate limited work queue. This is used to queue work to be
	// processed instead of performing it as soon as a change happens. This
	// means we can ensure we only process a fixed amount of resources at a
	// time, and makes it easy to ensure we are never processing the same item
	// simultaneously in two different workers.
	// workqueue：带限速的延迟队列。`[cache.ObjectName]` 是 Go 泛型（1.18+）的
	// 显式实例化，近似 Java 的 RateLimitingInterface<ObjectName>；但 Go 泛型
	// 运行期是真实类型（无 Java 的类型擦除）。队列里放的是 "namespace/name"
	// 结构化 key：只处理 key 而非对象快照，天然保证同一资源不会被两个 worker
	// 同时处理。
	workqueue workqueue.TypedRateLimitingInterface[cache.ObjectName]
	// recorder is an event recorder for recording Event resources to the
	// Kubernetes API.
	// recorder：向集群写 Event 资源（kubectl describe 里看到的 Events 表格就来自它）。
	recorder record.EventRecorder
}

// NewController returns a new sample controller
// 【学习注释】Go 没有 new 关键字和构造方法重载，惯例用 NewXxx 工厂函数返回
// *Controller（星号 = 指针，近似 Java 的对象引用；返回指针避免拷贝大结构体）。
// Go 惯例把 context 作为参数列表第一个参数，贯穿整个调用链。
func NewController(
	ctx context.Context,
	kubeclientset kubernetes.Interface,
	sampleclientset clientset.Interface,
	deploymentInformer appsinformers.DeploymentInformer,
	fooInformer informers.FooInformer) *Controller {
	logger := klog.FromContext(ctx)

	// Create event broadcaster
	// Add sample-controller types to the default Kubernetes Scheme so Events can be
	// logged for sample-controller types.
	// scheme.Scheme 是全局"类型注册表"（GVK ↔ Go 类型 的映射，类比 Jackson 的
	// ObjectMapper 注册子类型）。MustXxx 惯例：出错直接 panic——初始化失败就该快速失败。
	utilruntime.Must(samplescheme.AddToScheme(scheme.Scheme))
	logger.V(4).Info("Creating event broadcaster")

	// record.WithContext(ctx) 是"函数式选项"（functional options）模式：
	// 在可变参数里传若干 WithXxx 函数来配置对象，近似 Java 的 Builder 模式
	//（new Builder().withContext(ctx).build()），但不需要专门的 builder 类。
	eventBroadcaster := record.NewBroadcaster(record.WithContext(ctx))
	// Event 双写：一份打结构化日志（参数 0 = 无附加详细级别），一份写进集群 Event 资源。
	// &类型{字段: 值} 是"取地址的结构体字面量"，近似 new EventSinkImpl(...) 后再 setter。
	eventBroadcaster.StartStructuredLogging(0)
	// 链式调用 kubeclientset.CoreV1().Events("") 一路取到 Event 子资源客户端，
	// "" 表示所有 namespace，近似 REST 路径 /api/v1/events。
	eventBroadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kubeclientset.CoreV1().Events("")})
	recorder := eventBroadcaster.NewRecorder(scheme.Scheme, corev1.EventSource{Component: controllerAgentName})
	// 限速器：失败次数越多重试间隔越长（指数退避：5ms 起步、上限 1000s），
	// 外层再叠加全局令牌桶（每秒 50 个、桶容量 300）保护整个控制器。
	// rate.Limit(50) 是类型转换——Go 的显式转换（近似 Java 的 (double) 50 强转，
	// 但 Go 不允许隐式转换）。
	ratelimiter := workqueue.NewTypedMaxOfRateLimiter(
		workqueue.NewTypedItemExponentialFailureRateLimiter[cache.ObjectName](5*time.Millisecond, 1000*time.Second),
		&workqueue.TypedBucketRateLimiter[cache.ObjectName]{Limiter: rate.NewLimiter(rate.Limit(50), 300)},
	)

	// &Controller{...} 一次构造结构体并取地址：字段名 + 值的字面量写法，
	// 近似 Java 的 builder 链式赋值，但由语言原生支持。
	// 注意 HasSynced 不带括号：取的是方法本身（方法值），不是调用结果，
	// 等价于 Java 的 deploymentInformer.informer()::hasSynced。
	controller := &Controller{
		kubeclientset:     kubeclientset,
		sampleclientset:   sampleclientset,
		deploymentsLister: deploymentInformer.Lister(),
		deploymentsSynced: deploymentInformer.Informer().HasSynced,
		foosLister:        fooInformer.Lister(),
		foosSynced:        fooInformer.Informer().HasSynced,
		workqueue: workqueue.NewTypedRateLimitingQueueWithConfig(ratelimiter, workqueue.TypedRateLimitingQueueConfig[cache.ObjectName]{
			Logger: &logger,
		}),
		recorder: recorder,
	}

	logger.Info("Setting up event handlers")
	// Set up an event handler for when Foo resources change
	// 给 Foo 的 informer 注册回调。ResourceEventHandlerFuncs 是"一组函数字段"组成的
	// 结构体，相当于 Java 的监听器接口（如 PropertyChangeListener）+ lambda 实现：
	//   - AddFunc: controller.enqueueFoo —— 把方法当值传递（近似 this::enqueueFoo 方法引用）
	//   - UpdateFunc: func(old, new interface{}) —— 匿名函数（lambda）
	// interface{} 读作"任意类型"，相当于 Java 的 Object。
	// _, _ = 把两个返回值显式丢弃（Go 要求未使用的返回值必须显式处理）。
	_, _ = fooInformer.Informer().AddEventHandlerWithOptions(cache.ResourceEventHandlerFuncs{
		AddFunc: controller.enqueueFoo,
		UpdateFunc: func(old, new interface{}) {
			controller.enqueueFoo(new)
		},
	}, cache.HandlerOptions{Logger: &logger})
	// Set up an event handler for when Deployment resources change. This
	// handler will lookup the owner of the given Deployment, and if it is
	// owned by a Foo resource then the handler will enqueue that Foo resource for
	// processing. This way, we don't need to implement custom logic for
	// handling Deployment resources. More info on this pattern:
	// https://github.com/kubernetes/community/blob/8cafef897a22026d42f5e5bb3f104febe7e29830/contributors/devel/controllers.md
	// Deployment 变化的处理思路：不直接处理 Deployment，而是查它属于哪个 Foo、
	// 把那个 Foo 入队——"处理 owner 而不是从属对象"是控制器的通用模式。
	_, _ = deploymentInformer.Informer().AddEventHandlerWithOptions(cache.ResourceEventHandlerFuncs{
		AddFunc: controller.handleObject,
		UpdateFunc: func(old, new interface{}) {
			// new.(*appsv1.Deployment) 是类型断言：把接口值还原成具体类型，
			// 近似 Java 的 (Deployment) obj 强转，目的相同、写法不同。
			newDepl := new.(*appsv1.Deployment)
			oldDepl := old.(*appsv1.Deployment)
			if newDepl.ResourceVersion == oldDepl.ResourceVersion {
				// Periodic resync will send update events for all known Deployments.
				// Two different versions of the same Deployment will always have different RVs.
				// ResourceVersion 相同 = 没有真实变化（周期性 resync 触发的"假更新"），直接跳过。
				return
			}
			controller.handleObject(new)
		},
		DeleteFunc: controller.handleObject,
	}, cache.HandlerOptions{Logger: &logger})

	return controller
}

// Run will set up the event handlers for types we are interested in, as well
// as syncing informer caches and starting workers. It will block until stopCh
// is closed, at which point it will shutdown the workqueue and wait for
// workers to finish processing their current work items.
// 【学习注释】func (c *Controller) Run：这就是 Go 的"方法"——func 和函数名之间的
// (c *Controller) 叫"接收者"（receiver），c 相当于 Java 的 this。
// 用指针接收者 *Controller：方法内可修改 c 的状态，且避免每次调用拷贝整个结构体。
func (c *Controller) Run(ctx context.Context, workers int) error {
	// defer 把函数注册到"本函数返回时执行"的栈里（后注册先执行，LIFO），
	// 近似 try-finally，但更轻：无论哪条路径 return（甚至 panic）都会执行。
	// 先注册 HandleCrash 再注册 ShutDown → 实际执行顺序相反：先 ShutDown 再 HandleCrash。
	defer utilruntime.HandleCrashWithContext(ctx)
	defer c.workqueue.ShutDown()
	logger := klog.FromContext(ctx)

	// Start the informer factories to begin populating the informer caches
	logger.Info("Starting Foo controller")

	// Wait for the caches to be synced before starting workers
	logger.Info("Waiting for informer caches to sync")

	// if 可以带一条初始化语句（if ok := ...; !ok），变量 ok 只在 if/else 作用域内可用，
	// 这是 Go 的惯用法。ctx.Done() 返回一个 channel：ctx 取消时该 channel 被关闭，
	// 所有等待者同时醒来——效果类似 CountDownLatch + 取消广播。
	if ok := cache.WaitForCacheSync(ctx.Done(), c.deploymentsSynced, c.foosSynced); !ok {
		// fmt.Errorf 构造一个 error 值返回（不是 throw！由调用方决定怎么处理），
		// 近似 return new IllegalStateException(...)。
		return fmt.Errorf("failed to wait for caches to sync")
	}

	logger.Info("Starting workers", "count", workers)
	// Launch two workers to process Foo resources
	// Go 只有 for 一种循环关键字（没有 while/do-while）。
	// go 关键字为每个 worker 启动独立 goroutine（近似 executor.submit(runnable)）。
	// wait.UntilWithContext：反复调用 runWorker 直到 ctx 取消，且能捕获 panic，
	// 保证 worker 不会因为单次异常而死掉。
	for i := 0; i < workers; i++ {
		go wait.UntilWithContext(ctx, c.runWorker, time.Second)
	}

	logger.Info("Started workers")
	// 主 goroutine 阻塞在这里等退出信号：从 ctx.Done() 通道接收；
	// 通道被关闭时接收立即返回零值——这就是"优雅停机的等景点"，近似 latch.await()。
	<-ctx.Done()
	logger.Info("Shutting down workers")

	// return nil：没有错误时返回 nil（空）error，对应 Java 方法正常返回不抛异常。
	return nil
}

// runWorker is a long-running function that will continually call the
// processNextWorkItem function in order to read and process a message on the
// workqueue.
// 【学习注释】for 条件循环 = Java 的 while：processNextWorkItem 返回 false 时退出。
// 函数体只有循环本身，每轮处理一个队列元素。
func (c *Controller) runWorker(ctx context.Context) {
	for c.processNextWorkItem(ctx) {
	}
}

// processNextWorkItem will read a single work item off the workqueue and
// attempt to process it, by calling the syncHandler.
// 【学习注释】从队列取一个元素处理一次；返回 bool 告诉 runWorker 是否继续循环。
func (c *Controller) processNextWorkItem(ctx context.Context) bool {
	// Get 返回两个值：元素 + shutdown 标志——Go 用"多返回值"代替 Java 的
	// 异常/Optional/状态检查。队列关闭后 shutdown=true，worker 应退出。
	objRef, shutdown := c.workqueue.Get()
	logger := klog.FromContext(ctx)

	if shutdown {
		return false
	}

	// We call Done at the end of this func so the workqueue knows we have
	// finished processing this item. We also must remember to call Forget
	// if we do not want this work item being re-queued. For example, we do
	// not call Forget if a transient error occurs, instead the item is
	// put back on the workqueue and attempted again after a back-off
	// period.
	// 注册"处理完毕"回调：无论本函数从哪条路径 return（哪怕 panic），都会标记
	// 该元素已处理完；不标记的话队列会认为元素仍在处理中。defer 是 Go 版 finally。
	defer c.workqueue.Done(objRef)

	// Run the syncHandler, passing it the structured reference to the object to be synced.
	// 调谐核心：err == nil 即成功（对应 Java 里"没抛异常"）。
	err := c.syncHandler(ctx, objRef)
	if err == nil {
		// If no error occurs then we Forget this item so it does not
		// get queued again until another change happens.
		// Forget：清掉该元素的失败计数、重置退避；之后除非资源再次变化，不再重试。
		c.workqueue.Forget(objRef)
		logger.Info("Successfully synced", "objectName", objRef)
		return true
	}
	// there was a failure so be sure to report it.  This method allows for
	// pluggable error handling which can be used for things like
	// cluster-monitoring.
	utilruntime.HandleErrorWithContext(ctx, err, "Error syncing; requeuing for later retry", "objectReference", objRef)
	// since we failed, we should requeue the item to work on later.  This
	// method will add a backoff to avoid hotlooping on particular items
	// (they're probably still not going to work right away) and overall
	// controller protection (everything I've done is broken, this controller
	// needs to calm down or it can starve other useful work) cases.
	// 失败后限速重排：AddRateLimited 按限速器的退避策略延迟重新入队，
	// 避免对持续失败的资源热循环重试、拖垮控制器。
	c.workqueue.AddRateLimited(objRef)
	return true
}

// syncHandler compares the actual state with the desired, and attempts to
// converge the two. It then updates the Status block of the Foo resource
// with the current status of the resource.
// 【学习注释】调谐主逻辑（reconcile）：对齐"期望状态(Foo.Spec)"与"实际状态(Deployment)"。
// 类比 Java：一个"比较两个 DTO，把实际的那个改到与期望一致"的服务方法。
func (c *Controller) syncHandler(ctx context.Context, objectRef cache.ObjectName) error {
	// 给日志附加上下文字段（结构化日志的键值对），类似 MDC / 日志埋点。
	logger := klog.LoggerWithValues(klog.FromContext(ctx), "objectRef", objectRef)

	// Get the Foo resource with this namespace/name
	// 从【本地缓存】读 Foo，不发网络请求（这正是 Lister 存在的意义）。
	// 返回两个值：对象 + error；Go 没有 null 检查的惯例，而是错误值检查。
	foo, err := c.foosLister.Foos(objectRef.Namespace).Get(objectRef.Name)
	if err != nil {
		// The Foo resource may no longer exist, in which case we stop
		// processing.
		// errors.IsNotFound(err) 判断错误类型，近似 Java 的
		// catch (NotFoundException e) / instanceof 判断——但没有异常栈开销。
		if errors.IsNotFound(err) {
			utilruntime.HandleErrorWithContext(ctx, err, "Foo referenced by item in work queue no longer exists", "objectReference", objectRef)
			// Foo 已被删除 → 无可调谐，吞掉错误返回 nil（不重试）。
			return nil
		}

		return err
	}

	// 直接访问字段（内嵌 ObjectMeta 里的字段也能这样一路点下去）。
	deploymentName := foo.Spec.DeploymentName
	// "" 是 string 的零值：Go 没有 null 字符串，判空就是 == ""（对应 Java 的
	// str.isEmpty()，且永远不会 NPE）。
	if deploymentName == "" {
		// We choose to absorb the error here as the worker would requeue the
		// resource otherwise. Instead, the next time the resource is updated
		// the resource will be queued again.
		// 用户还没填 deploymentName：记录后返回 nil（不重试）——
		// 等 Foo 下次被更新时会再次入队，到时再检查。
		utilruntime.HandleErrorWithContext(ctx, nil, "Deployment name missing from object reference", "objectReference", objectRef)
		return nil
	}

	// Get the deployment with the name specified in Foo.spec
	deployment, err := c.deploymentsLister.Deployments(foo.Namespace).Get(deploymentName)
	// If the resource doesn't exist, we'll create it
	// 缓存里查不到 → 用 newDeployment(foo) 造一个并真正调 API 创建。
	// 注意这里用 = 复用上面已声明的 err（不是 := 重新声明）。
	if errors.IsNotFound(err) {
		deployment, err = c.kubeclientset.AppsV1().Deployments(foo.Namespace).Create(ctx, newDeployment(foo), metav1.CreateOptions{FieldManager: FieldManager})
	}

	// If an error occurs during Get/Create, we'll requeue the item so we can
	// attempt processing again later. This could have been caused by a
	// temporary network failure, or any other transient reason.
	// 直接 return err：让上层 processNextWorkItem 走限速重试（类似往上层抛异常）。
	if err != nil {
		return err
	}

	// If the Deployment is not controlled by this Foo resource, we should log
	// a warning to the event recorder and return error msg.
	// IsControlledBy：检查 Deployment 的 ownerReferences 是否指向本 Foo
	//（类比检查外键归属，防止控制器抢占/误管别人的 Deployment）。
	if !metav1.IsControlledBy(deployment, foo) {
		// fmt.Sprintf 格式化字符串，近似 String.format；%q 会给字符串加引号转义。
		msg := fmt.Sprintf(MessageResourceExists, deployment.Name)
		// 记录一条 Warning 级别的 Kubernetes Event。
		c.recorder.Event(foo, corev1.EventTypeWarning, ErrResourceExists, msg)
		// 构造 error 返回 → 触发上层限速重试。
		return fmt.Errorf("%s", msg)
	}

	// If this number of the replicas on the Foo resource is specified, and the
	// number does not equal the current desired replicas on the Deployment, we
	// should update the Deployment resource.
	// foo.Spec.Replicas 是 *int32（可为 nil）：先判 nil，再用 * 解引用取值——
	// 等价于 Java 的 Integer != null && intValue() 比较（Go 的 *p 近似自动拆箱，
	// 但必须显式写 *，且对 nil 解引用会 panic，所以必须先判空）。
	if foo.Spec.Replicas != nil && *foo.Spec.Replicas != *deployment.Spec.Replicas {
		logger.V(4).Info("Update deployment resource", "currentReplicas", *deployment.Spec.Replicas, "desiredReplicas", *foo.Spec.Replicas)
		// 期望副本数变了 → 调 API 更新 Deployment。
		deployment, err = c.kubeclientset.AppsV1().Deployments(foo.Namespace).Update(ctx, newDeployment(foo), metav1.UpdateOptions{FieldManager: FieldManager})
	}

	// If an error occurs during Update, we'll requeue the item so we can
	// attempt processing again later. This could have been caused by a
	// temporary network failure, or any other transient reason.
	if err != nil {
		return err
	}

	// Finally, we update the status block of the Foo resource to reflect the
	// current state of the world
	err = c.updateFooStatus(ctx, foo, deployment)
	if err != nil {
		return err
	}

	c.recorder.Event(foo, corev1.EventTypeNormal, SuccessSynced, MessageResourceSynced)
	return nil
}

// 【学习注释】更新 Foo 的 Status 子资源：把 Deployment 的可用副本数回写到 Foo.status。
func (c *Controller) updateFooStatus(ctx context.Context, foo *samplev1alpha1.Foo, deployment *appsv1.Deployment) error {
	// NEVER modify objects from the store. It's a read-only, local cache.
	// You can use DeepCopy() to make a deep copy of original object and modify this copy
	// Or create a copy manually for better performance
	// 大坑预警（Java 背景容易踩）：Go 的对象/切片/Map 是"引用语义"，
	// 直接改 foo 会污染 informer 的共享缓存，所有读缓存的人都会看到脏数据。
	// 所以必须 DeepCopy 出副本再改，近似对共享缓存对象做防御性拷贝。
	fooCopy := foo.DeepCopy()
	fooCopy.Status.AvailableReplicas = deployment.Status.AvailableReplicas
	// If the CustomResourceSubresources feature gate is not enabled,
	// we must use Update instead of UpdateStatus to update the Status block of the Foo resource.
	// UpdateStatus will not allow changes to the Spec of the resource,
	// which is ideal for ensuring nothing other than resource status has been updated.
	// UpdateStatus 只更新 /status 子资源，且不允许顺带改 Spec——
	// 防止控制器意外覆盖用户声明的期望状态。
	// _, err := ：第一个返回值（更新后的对象）不需要，用 _ 丢弃。
	_, err := c.sampleclientset.SamplecontrollerV1alpha1().Foos(foo.Namespace).UpdateStatus(ctx, fooCopy, metav1.UpdateOptions{FieldManager: FieldManager})
	// 把 err 原样返回给调用方，由它决定是否重试。
	return err
}

// enqueueFoo takes a Foo resource and converts it into a namespace/name
// string which is then put onto the work queue. This method should *not* be
// passed resources of any type other than Foo.
// 【学习注释】把 Foo 转成队列元素（namespace/name）并入队。
// 参数类型 interface{}：能接收任意对象，近似 Java 的 Object 参数。
func (c *Controller) enqueueFoo(obj interface{}) {
	// if 初始化语句 + else：objectRef/err 只在 if-else 内可见。
	// "if err != nil 则处理错误并 return，否则继续"是 Go 错误处理的标准姿势
	//（没有 try/catch，错误顺着 if/else/return 流转）。
	if objectRef, err := cache.ObjectToName(obj); err != nil {
		utilruntime.HandleError(err)
		return
	} else {
		c.workqueue.Add(objectRef)
	}
}

// handleObject will take any resource implementing metav1.Object and attempt
// to find the Foo resource that 'owns' it. It does this by looking at the
// objects metadata.ownerReferences field for an appropriate OwnerReference.
// It then enqueues that Foo resource to be processed. If the object does not
// have an appropriate OwnerReference, it will simply be skipped.
// 【学习注释】Deployment 的增/改/删事件都会进到这里：找出它的 owner（Foo）
// 并让 Foo 入队——自己不处理 Deployment，只处理 Foo。
func (c *Controller) handleObject(obj interface{}) {
	// 先声明接口类型变量（零值是 nil）和 bool，供下面的类型断言赋值——
	// 因为类型断言要往这两个变量里写结果。
	var object metav1.Object
	var ok bool
	logger := klog.FromContext(context.Background())
	// obj.(metav1.Object) 带逗号 ok 的类型断言：失败不 panic，ok=false，
	// 近似 Java 的 instanceof 判断 + 强转一步完成。
	// 注意这里用 = 而非 := ：object/ok 是上面已声明的变量。
	if object, ok = obj.(metav1.Object); !ok {
		// 对象删得太快、缓存里来不及记录时，informer 会传来"墓碑"
		//（DeletedFinalStateUnknown，包裹着最后已知状态）。
		// 注意 := 在这个新作用域创建了【新的】tombstone 和 ok（遮蔽外层的 ok，
		// 称为 shadowing），与 Java 内层局部变量遮蔽外层同名变量行为一致。
		tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			// If the object value is not too big and does not contain sensitive information then
			// it may be useful to include it.
			utilruntime.HandleErrorWithContext(context.Background(), nil, "Error decoding object, invalid type", "type", fmt.Sprintf("%T", obj))
			return
		}
		object, ok = tombstone.Obj.(metav1.Object)
		if !ok {
			// If the object value is not too big and does not contain sensitive information then
			// it may be useful to include it.
			utilruntime.HandleErrorWithContext(context.Background(), nil, "Error decoding object tombstone, invalid type", "type", fmt.Sprintf("%T", tombstone.Obj))
			return
		}
		logger.V(4).Info("Recovered deleted object", "resourceName", object.GetName())
	}
	logger.V(4).Info("Processing object", "object", klog.KObj(object))
	// GetControllerOf 返回 *OwnerReference 或 nil——Go 判空就是 != nil
	//（近似 Java 的 Optional.isPresent() 或 != null 判断）。
	if ownerRef := metav1.GetControllerOf(object); ownerRef != nil {
		// If this object is not owned by a Foo, we should not do anything more
		// with it.
		// 不是 Foo 拥有的（比如属于 StatefulSet 的 Deployment）→ 不处理。
		if ownerRef.Kind != "Foo" {
			return
		}

		// owner 存在但从缓存查不到 → Foo 已被删，Deployment 成了孤儿，
		// 由 K8s 垃圾回收器按 ownerReferences 处理，这里直接忽略。
		foo, err := c.foosLister.Foos(object.GetNamespace()).Get(ownerRef.Name)
		if err != nil {
			logger.V(4).Info("Ignore orphaned object", "object", klog.KObj(object), "foo", ownerRef.Name)
			return
		}

		// 找到 owner Foo → 让它入队，交给 syncHandler 调谐。
		c.enqueueFoo(foo)
		return
	}
}

// newDeployment creates a new Deployment for a Foo resource. It also sets
// the appropriate OwnerReferences on the resource so handleObject can discover
// the Foo resource that 'owns' it.
// 【学习注释】纯函数：根据 Foo 生成期望的 Deployment 对象（只构造、不发请求）。
func newDeployment(foo *samplev1alpha1.Foo) *appsv1.Deployment {
	// map[string]string 字面量：近似 Java 的 Map.of("app", "nginx", ...)。
	labels := map[string]string{
		"app":        "nginx",
		"controller": foo.Name,
	}
	// 返回嵌套的结构体字面量——整棵对象树一次写完，像手写 JSON。
	// Java 里通常是一串 new + setter 或 builder；Go 直接用字面量 + 字段名，
	// 冗长但一目了然，且编译器强制字段名正确。
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foo.Spec.DeploymentName,
			Namespace: foo.Namespace,
			// OwnerReferences 是"所有权"声明：删 Foo 会级联删 Deployment
			//（K8s 垃圾回收器依据）。[]metav1.OwnerReference{...} 是切片字面量
			//（近似 List<OwnerReference>）；NewControllerRef 返回指针，
			// 前面的 * 把指针解引用成值再放进切片。
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(foo, samplev1alpha1.SchemeGroupVersion.WithKind("Foo")),
			},
		},
		// 期望副本数直接复用 Foo.Spec.Replicas 这个指针（两处共享同一块内存，
		// Foo 改了这里跟着变——注意共享指针的影响）。
		Spec: appsv1.DeploymentSpec{
			Replicas: foo.Spec.Replicas,
			// &metav1.LabelSelector{...}：对字面量取地址，相当于 new LabelSelector() 后赋值。
			Selector: &metav1.LabelSelector{
				MatchLabels: labels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					// 切片里放一个匿名结构体字面量：跑一个 nginx 容器。
					Containers: []corev1.Container{
						{
							Name:  "nginx",
							Image: "nginx:latest",
						},
					},
				},
			},
		},
	}
}
