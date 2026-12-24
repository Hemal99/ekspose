package main

import (
	"flag"
	"fmt"
	"time"

	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {

	kubeconfig := flag.String("kubeconfig", "/home/hper4968/.kube/config", "location to yor kubeconfig file")

	config, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)

	if err != nil {
		// handle err
		fmt.Printf("error %s building config from flogs\n", err.Error())

		config, err = rest.InClusterConfig() // get configuration from Pod's default service account (In the cluster creation default SA will automatically creates and when pod creation the default SA will automatically bind to that pod)
		if err != nil {
			fmt.Println("error %s, getting inclusterconfig", err.Error())
		}
	}

	clientset, err := kubernetes.NewForConfig(config)

	if err != nil {
		fmt.Printf("error %s creating clientset \n", err.Error())

	}

	ch := make(chan struct{})

	informers := informers.NewSharedInformerFactory(clientset, 10*time.Minute)

	c := NewController(clientset, informers.Apps().V1().Deployments())
	informers.Start(ch)
	c.run(ch)

}
