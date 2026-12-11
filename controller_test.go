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

// 【学习注释】controller_test.go —— Go 的单元测试。约定：
//
//   - 文件名必须以 _test.go 结尾（go build 忽略，go test 才编译）
//   - 测试函数签名固定为 func TestXxx(t *testing.T)，近似 JUnit 的 @Test
//   - 无需注解、无需反射扫描，go test 直接调用这些函数
//
// 本文件用 fake clientset + 预填的本地缓存做"不连集群"的控制器单元测试。
package main

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	apps "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/diff"
	kubeinformers "k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	core "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/klog/v2/ktesting"
	"k8s.io/utils/ptr"

	samplecontroller "k8s.io/sample-controller/pkg/apis/samplecontroller/v1alpha1"
	"k8s.io/sample-controller/pkg/generated/clientset/versioned/fake"
	informers "k8s.io/sample-controller/pkg/generated/informers/externalversions"
)

// 【学习注释】包级变量存的是"函数值"（函数是一等公民，可存进变量）：
// alwaysReady 等价于 Java 的 Supplier<Boolean> alwaysReady = () -> true。
// 测试里用它替换 HasSynced，跳过"等待缓存同步"这一步。
var (
	alwaysReady        = func() bool { return true }
	noResyncPeriodFunc = func() time.Duration { return 0 }
)

// 【学习注释】fixture：手工写的"测试夹具"，集中管理被测控制器和它的全部依赖，
// 相当于 JUnit 里 @BeforeEach 搭建的那套上下文，只是显式用结构体承载。
type fixture struct {
	// t *testing.T：报错/断言都要通过它（t.Errorf 近似 JUnit 的 fail/assert）。
	t *testing.T

	// 两个 fake 客户端：内存版 clientset，请求不落集群，且会记录每一次 API 操作
	// 供断言（近似 Java 测试里的 Mockito mock + verify）。
	client     *fake.Clientset
	kubeclient *k8sfake.Clientset
	// Objects to put in the store.
	fooLister        []*samplecontroller.Foo
	deploymentLister []*apps.Deployment
	// Actions expected to happen on the client.
	kubeactions []core.Action
	actions     []core.Action
	// Objects from here preloaded into NewSimpleFake.
	kubeobjects []runtime.Object
	objects     []runtime.Object
}

// newFixture 构造空夹具。&fixture{} 取地址的字面量初始化（近似 new Fixture()）。
func newFixture(t *testing.T) *fixture {
	f := &fixture{}
	f.t = t
	// 空切片初始化：[]runtime.Object{} 近似 new ArrayList<Object>()。
	f.objects = []runtime.Object{}
	f.kubeobjects = []runtime.Object{}
	return f
}

// newFoo 构造测试用的 Foo 资源。replicas 用 *int32 传"可空的整数"
// （nil 表示未指定，与业务代码保持一致）。
func newFoo(name string, replicas *int32) *samplecontroller.Foo {
	return &samplecontroller.Foo{
		TypeMeta: metav1.TypeMeta{APIVersion: samplecontroller.SchemeGroupVersion.String()},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: metav1.NamespaceDefault,
		},
		Spec: samplecontroller.FooSpec{
			DeploymentName: fmt.Sprintf("%s-deployment", name),
			Replicas:       replicas,
		},
	}
}

// 方法接收者 f *fixture：这是夹具的初始化方法；返回值列表有三个（多返回值）。
func (f *fixture) newController(ctx context.Context) (*Controller, informers.SharedInformerFactory, kubeinformers.SharedInformerFactory) {
	// 用预置对象建 fake clientset；f.objects... 的 ... 把切片展开成可变参数
	//（近似 Java varargs 传数组展开）。
	f.client = fake.NewClientset(f.objects...)
	f.kubeclient = k8sfake.NewClientset(f.kubeobjects...)

	i := informers.NewSharedInformerFactory(f.client, noResyncPeriodFunc())
	k8sI := kubeinformers.NewSharedInformerFactory(f.kubeclient, noResyncPeriodFunc())

	c := NewController(ctx, f.kubeclient, f.client,
		k8sI.Apps().V1().Deployments(), i.Samplecontroller().V1alpha1().Foos())

	// 测试短路：把 HasSynced 换成"永远就绪"的函数值，避免等真实缓存同步。
	c.foosSynced = alwaysReady
	c.deploymentsSynced = alwaysReady
	// 空的事件记录器（只吞不吐），近似 Mockito 的 doNothing mock。
	c.recorder = &record.FakeRecorder{}

	// 把预置对象直接塞进 informer 的本地缓存（GetIndexer().Add），
	// 模拟"集群里已经有这些资源"。for range 是 Go 的 for-each：
	// 第一个变量是下标（用 _ 忽略），第二个是元素值。
	for _, f := range f.fooLister {
		i.Samplecontroller().V1alpha1().Foos().Informer().GetIndexer().Add(f)
	}

	for _, d := range f.deploymentLister {
		k8sI.Apps().V1().Deployments().Informer().GetIndexer().Add(d)
	}

	return c, i, k8sI
}

// run：跑一遍同步逻辑，并断言"不报错"。
func (f *fixture) run(ctx context.Context, fooRef cache.ObjectName) {
	f.runController(ctx, fooRef, true, false)
}

// runExpectError：预期 syncHandler 返回 error（断言"应该失败"）。
func (f *fixture) runExpectError(ctx context.Context, fooRef cache.ObjectName) {
	f.runController(ctx, fooRef, true, true)
}

// runController 是夹具的主执行器：建控制器 → 启 informer → 调一次 syncHandler →
// 把实际发生的 API 操作与预期逐条比对（近似 Mockito 的 verify 逐条校验）。
func (f *fixture) runController(ctx context.Context, fooRef cache.ObjectName, startInformers bool, expectError bool) {
	// 多返回值一次接收三个变量。
	c, i, k8sI := f.newController(ctx)
	if startInformers {
		i.StartWithContext(ctx)
		k8sI.StartWithContext(ctx)
	}

	// 直接调用被测方法（不走队列），断言成功/失败与预期一致。
	// t.Errorf 记录失败但继续执行；%v 是通用格式化占位符（近似 toString）。
	err := c.syncHandler(ctx, fooRef)
	if !expectError && err != nil {
		f.t.Errorf("error syncing foo: %v", err)
	} else if expectError && err == nil {
		f.t.Error("expected error syncing foo, got nil")
	}

	// 取出 fake 客户端记录到的所有 API 操作，过滤掉 list/watch 后逐条比对。
	// len() 是内置函数取长度；actions[i:] 是切片表达式（从 i 截到末尾），
	// 近似 Java 的 list.subList(i, size)。
	actions := filterInformerActions(f.client.Actions())
	for i, action := range actions {
		if len(f.actions) < i+1 {
			// 实际发生的比预期的多：报错并 break。%+v 打印结构体时带字段名。
			f.t.Errorf("%d unexpected actions: %+v", len(actions)-len(f.actions), actions[i:])
			break
		}

		expectedAction := f.actions[i]
		checkAction(expectedAction, action, f.t)
	}

	// 预期的比实际的多：说明该发生的 API 调用没有发生。
	if len(f.actions) > len(actions) {
		f.t.Errorf("%d additional expected actions:%+v", len(f.actions)-len(actions), f.actions[len(actions):])
	}

	k8sActions := filterInformerActions(f.kubeclient.Actions())
	for i, action := range k8sActions {
		if len(f.kubeactions) < i+1 {
			f.t.Errorf("%d unexpected actions: %+v", len(k8sActions)-len(f.kubeactions), k8sActions[i:])
			break
		}

		expectedAction := f.kubeactions[i]
		checkAction(expectedAction, action, f.t)
	}

	if len(f.kubeactions) > len(k8sActions) {
		f.t.Errorf("%d additional expected actions:%+v", len(f.kubeactions)-len(k8sActions), f.kubeactions[len(k8sActions):])
	}
}

// checkAction verifies that expected and actual actions are equal and both have
// same attached resources
// 【学习注释】比对两个 action 的动词（GET/POST...）、资源类型和子资源是否一致。
func checkAction(expected, actual core.Action, t *testing.T) {
	if !(expected.Matches(actual.GetVerb(), actual.GetResource().Resource) && actual.GetSubresource() == expected.GetSubresource()) {
		t.Errorf("Expected\n\t%#v\ngot\n\t%#v", expected, actual)
		return
	}

	if reflect.TypeOf(actual) != reflect.TypeOf(expected) {
		t.Errorf("Action has wrong type. Expected: %t. Got: %t", expected, actual)
		return
	}

	// switch + 类型：Go 的"类型 switch"，按接口背后的具体类型分支处理，
	// 近似 Java 的 if (x instanceof A) ... else if (x instanceof B) ...，但更整洁。
	// 变量 a 在每个 case 里自动成为对应具体类型的值。
	switch a := actual.(type) {
	case core.CreateActionImpl:
		// 类型断言；e, _ := 表示丢弃 ok 标志（此处上下文已保证类型，不会 panic）。
		// reflect.DeepEqual 深比较两个对象的全部字段，近似 Objects.equals 的递归版。
		e, _ := expected.(core.CreateActionImpl)
		expObject := e.GetObject()
		object := a.GetObject()

		if !reflect.DeepEqual(expObject, object) {
			t.Errorf("Action %s %s has wrong object\nDiff:\n %s",
				a.GetVerb(), a.GetResource().Resource, diff.ObjectGoPrintSideBySide(expObject, object))
		}
	case core.UpdateActionImpl:
		e, _ := expected.(core.UpdateActionImpl)
		expObject := e.GetObject()
		object := a.GetObject()

		if !reflect.DeepEqual(expObject, object) {
			t.Errorf("Action %s %s has wrong object\nDiff:\n %s",
				a.GetVerb(), a.GetResource().Resource, diff.ObjectGoPrintSideBySide(expObject, object))
		}
	case core.PatchActionImpl:
		e, _ := expected.(core.PatchActionImpl)
		expPatch := e.GetPatch()
		patch := a.GetPatch()

		if !reflect.DeepEqual(expPatch, patch) {
			t.Errorf("Action %s %s has wrong patch\nDiff:\n %s",
				a.GetVerb(), a.GetResource().Resource, diff.ObjectGoPrintSideBySide(expPatch, patch))
		}
	default:
		t.Errorf("Uncaptured Action %s %s, you should explicitly add a case to capture it",
			actual.GetVerb(), actual.GetResource().Resource)
	}
}

// filterInformerActions filters list and watch actions for testing resources.
// Since list and watch don't change resource state we can filter it to lower
// nose level in our tests.
// 【学习注释】过滤掉 list/watch：informer 启动时的固定动作，与断言无关，过滤掉降噪。
func filterInformerActions(actions []core.Action) []core.Action {
	// 收集结果用 ret := []core.Action{} + append（Go 切片的动态追加，
	// 近似 list.add；append 可能扩容并返回新切片头，必须接住返回值）。
	ret := []core.Action{}
	// && / || 的短路求值与 Java 相同。
	for _, action := range actions {
		if len(action.GetNamespace()) == 0 &&
			(action.Matches("list", "foos") ||
				action.Matches("watch", "foos") ||
				action.Matches("list", "deployments") ||
				action.Matches("watch", "deployments")) {
			continue
		}
		ret = append(ret, action)
	}

	return ret
}

// 【学习注释】下面三个 expectXxx：往夹具里"登记预期"，类似 Mockito 的
// when(...)/verify(...)。append 必须写 f.kubeactions = append(...)：
// 切片追加可能扩容，返回值是新切片头，不能只调用不接收。
func (f *fixture) expectCreateDeploymentAction(d *apps.Deployment) {
	f.kubeactions = append(f.kubeactions, core.NewCreateAction(schema.GroupVersionResource{Resource: "deployments"}, d.Namespace, d))
}

func (f *fixture) expectUpdateDeploymentAction(d *apps.Deployment) {
	f.kubeactions = append(f.kubeactions, core.NewUpdateAction(schema.GroupVersionResource{Resource: "deployments"}, d.Namespace, d))
}

func (f *fixture) expectUpdateFooStatusAction(foo *samplecontroller.Foo) {
	action := core.NewUpdateSubresourceAction(schema.GroupVersionResource{Resource: "foos"}, "status", foo.Namespace, foo)
	f.actions = append(f.actions, action)
}

// getRef：把 Foo 转成队列元素 ObjectName（namespace/name），与业务代码的入队格式一致。
func getRef(foo *samplecontroller.Foo, t *testing.T) cache.ObjectName {
	ref := cache.MetaObjectToName(foo)
	return ref
}

// TestCreatesDeployment 场景：集群里只有 Foo、没有 Deployment
// → 预期：创建 Deployment + 更新 Foo.status（最典型的"调谐创建"路径）。
// ptr.To[int32](1) 是泛型工具函数：造一个指向 1 的 *int32（近似 Optional.of(1)）。
func TestCreatesDeployment(t *testing.T) {
	f := newFixture(t)
	foo := newFoo("test", ptr.To[int32](1))
	// 测试专用 ctx：第一个返回值（logger）不需要，用 _ 丢弃。
	_, ctx := ktesting.NewTestContext(t)

	// Foo 同时放进"缓存"(fooLister) 和 fake 客户端的初始对象(objects)。
	f.fooLister = append(f.fooLister, foo)
	f.objects = append(f.objects, foo)

	// 登记两条预期动作：Create Deployment、Update Foo status。
	expDeployment := newDeployment(foo)
	f.expectCreateDeploymentAction(expDeployment)
	f.expectUpdateFooStatusAction(foo)

	f.run(ctx, getRef(foo, t))
}

// TestDoNothing 场景：Foo 和它拥有的 Deployment 都已存在且一致
// → 预期：除了更新 status 什么都不做（幂等性验证）。
func TestDoNothing(t *testing.T) {
	f := newFixture(t)
	foo := newFoo("test", ptr.To[int32](1))
	_, ctx := ktesting.NewTestContext(t)

	d := newDeployment(foo)

	f.fooLister = append(f.fooLister, foo)
	f.objects = append(f.objects, foo)
	f.deploymentLister = append(f.deploymentLister, d)
	f.kubeobjects = append(f.kubeobjects, d)

	f.expectUpdateFooStatusAction(foo)
	f.run(ctx, getRef(foo, t))
}

// TestUpdateDeployment 场景：Foo 期望副本数从 1 改成 2
// → 预期：对 Deployment 发起 Update（调谐"期望 ≠ 实际"）。
func TestUpdateDeployment(t *testing.T) {
	f := newFixture(t)
	foo := newFoo("test", ptr.To[int32](1))
	_, ctx := ktesting.NewTestContext(t)

	d := newDeployment(foo)

	// Update replicas
	// 改期望值：Replicas 指针换成指向 2 的 *int32，再按新值重建期望对象。
	foo.Spec.Replicas = ptr.To[int32](2)
	expDeployment := newDeployment(foo)

	f.fooLister = append(f.fooLister, foo)
	f.objects = append(f.objects, foo)
	f.deploymentLister = append(f.deploymentLister, d)
	f.kubeobjects = append(f.kubeobjects, d)

	f.expectUpdateFooStatusAction(foo)
	f.expectUpdateDeploymentAction(expDeployment)
	f.run(ctx, getRef(foo, t))
}

// TestNotControlledByUs 场景：同名 Deployment 存在但不归本 Foo 所有
// （清空 OwnerReferences）→ 预期：syncHandler 返回 error（防止误管别人的资源）。
func TestNotControlledByUs(t *testing.T) {
	f := newFixture(t)
	foo := newFoo("test", ptr.To[int32](1))
	_, ctx := ktesting.NewTestContext(t)

	d := newDeployment(foo)

	// 清空 owner 引用，模拟"这个 Deployment 是别人创建的"。
	d.ObjectMeta.OwnerReferences = []metav1.OwnerReference{}

	f.fooLister = append(f.fooLister, foo)
	f.objects = append(f.objects, foo)
	f.deploymentLister = append(f.deploymentLister, d)
	f.kubeobjects = append(f.kubeobjects, d)

	f.runExpectError(ctx, getRef(foo, t))
}
