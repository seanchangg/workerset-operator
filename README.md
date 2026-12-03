# workerset-operator
A small controller for rendezvous and coordinated startup with torch.init_process_group. Includes a working reconciliation loop that installs a headless service, manages a mock VM, and handles state transitions of pods from starting -> running vs. running -> broken. When one pod breaks, the controller restarts all pods and tracks # of total restarts, avoiding double-counts by coordinating between terminating vs. broken check. 

The headless service supports peer discovery using MASTER_ADDR and MASTER_PORT environment variables, which are Pytorch's default implementation. By default, worker-0 is the master address and pods attempt to connect on port 8080. 


