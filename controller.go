package main

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	appsinformers "k8s.io/client-go/informers/apps/v1"
	"k8s.io/client-go/kubernetes"
	applisters "k8s.io/client-go/listers/apps/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
)

type controller struct {
	clientset     kubernetes.Interface
	depLister     applisters.DeploymentLister
	depCacheSyncd cache.InformerSynced
	queue         workqueue.RateLimitingInterface
}

func NewController(clientset kubernetes.Interface, depInformer appsinformers.DeploymentInformer) *controller {
	c := &controller{
		clientset:     clientset,
		depLister:     depInformer.Lister(),
		depCacheSyncd: depInformer.Informer().HasSynced,
		queue:         workqueue.NewNamedRateLimitingQueue(workqueue.DefaultControllerRateLimiter(), "ekspose"),
	}

	depInformer.Informer().AddEventHandler(
		cache.ResourceEventHandlerFuncs{
			AddFunc:    c.handleAdd,
			DeleteFunc: c.handleDel,
		},
	)

	return c

}

func (c *controller) run(ch <-chan struct{}) {
	fmt.Println("Starting controller")
	if !cache.WaitForCacheSync(ch, c.depCacheSyncd) {
		fmt.Printf("waiting for ache to be synced\n")
	}

	go wait.Until(c.worker, 1*time.Second, ch)

	<-ch
}

func (c *controller) worker() {

	for c.processItem() {

	}
}

func (c *controller) processItem() bool {
	item, shutdown := c.queue.Get()
	if shutdown {
		return false
	}

	defer c.queue.Done(item)

	defer c.queue.Forget(item) // To make sure same item will not processes twice

	key, err := cache.MetaNamespaceKeyFunc(item)
	if err != nil {
		fmt.Println("splitting key into namespace and name %s \n", err.Error())
		return false
	}

	ns, name, err := cache.SplitMetaNamespaceKey(key)

	if err != nil {
		fmt.Printf("Splitting key into namespace and name %s\n", err.Error())
	}

	// Check if the Deployment still exists in the local cache
	_, err = c.depLister.Deployments(ns).Get(name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// Deployment was deleted -> run delete logic
			if err := c.syncDelete(ns, name); err != nil {
				fmt.Printf("syncDelete error: %s\n", err.Error())
				c.queue.AddRateLimited(item) // retry on transient errors
				return true
			}
			c.queue.Forget(item)
			return true
		}
		// Some other unexpected cache error
		fmt.Printf("getting deployment from lister: %s\n", err.Error())
		return true
	}

	err = c.SyncDeployment(ns, name)

	if err != nil {
		fmt.Printf("Sync Deployment Error  %s\n", err.Error())

	}

	return true

}

func (c *controller) SyncDeployment(ns, name string) error {
	ctx := context.Background()

	dep, err := c.depLister.Deployments(ns).Get(name) // dep type is (var dep *appsv1.Deployment) - In a type: var dep *appsv1.Deployment (A Pointer) When * is placed in front of a type, it means pointer.
	if err != nil {
		fmt.Printf("creating service %s \n", err.Error())
	}

	// create service
	svc := corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      dep.Name,
			Namespace: ns,
		},
		Spec: corev1.ServiceSpec{
			Selector: depLabels(*dep), // In an expression: depLabels(*dep) (Dereferencing) -When * is placed in front of a variable, it means dereference (i.e., "go to that memory address and grab the actual value stored there").
			Ports: []corev1.ServicePort{
				corev1.ServicePort{
					Name: "http",
					Port: 80,
				},
			},
		},
	}

	serv, err := c.clientset.CoreV1().Services(ns).Create(ctx, &svc, metav1.CreateOptions{})

	if err != nil {
		return fmt.Errorf("creating service: %w", err)
	}

	// create ingress
	return createIngress(ctx, c.clientset, serv)
}

func createIngress(ctx context.Context, client kubernetes.Interface, svc *corev1.Service) error {
	pathType := netv1.PathTypePrefix

	ingress := netv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svc.Name,      // In Go, when you have a pointer to a struct (svc *corev1.Service), Go automatically dereferences the pointer when you use the dot (.) operator to access its fields.
			Namespace: svc.Namespace, // is valid and idiomatic Go. Behind the scenes, the Go compiler treats svc.Name as (*svc).Name and svc.Namespace as (*svc).Namespace.
			Annotations: map[string]string{
				"nginx.ingress.kubernetes.io/rewrite-target": "/",
			},
		},
		Spec: netv1.IngressSpec{
			Rules: []netv1.IngressRule{
				{
					IngressRuleValue: netv1.IngressRuleValue{
						HTTP: &netv1.HTTPIngressRuleValue{
							Paths: []netv1.HTTPIngressPath{
								{
									Path:     fmt.Sprintf("/%s", svc.Name),
									PathType: &pathType,
									Backend: netv1.IngressBackend{
										Service: &netv1.IngressServiceBackend{
											Name: svc.Name,
											Port: netv1.ServiceBackendPort{
												Number: 80,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	_, err := client.NetworkingV1().Ingresses(svc.Namespace).Create(ctx, &ingress, metav1.CreateOptions{})
	return err
}

func depLabels(dep appsv1.Deployment) map[string]string {
	return dep.Spec.Template.Labels
}

func (c *controller) handleAdd(obj interface{}) {
	fmt.Println("add was called")
	c.queue.Add(obj)
}

func (c *controller) handleDel(obj interface{}) {
	fmt.Println("Del was called")
	c.queue.Add(obj)

}

func (c *controller) syncDelete(ns, name string) error {
	ctx := context.Background()

	// Delete the Ingress
	err := c.clientset.NetworkingV1().Ingresses(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting ingress: %w", err)
	}

	// Delete the Service
	err = c.clientset.CoreV1().Services(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting service: %w", err)
	}

	fmt.Printf("deleted service and ingress for %s/%s\n", ns, name)
	return nil
}

func (c *controller) deleteIngress(ns, name string) error {
	ctx := context.Background()

	err := c.clientset.NetworkingV1().Ingresses(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil {
		return fmt.Errorf("deleting ingress: %w", err)
	}

	return nil
}

func (c *controller) deleteService(ns, name string) error {
	ctx := context.Background()

	err := c.clientset.CoreV1().Services(ns).Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil {
		return fmt.Errorf("deleting service: %w", err)
	}

	return nil
}
