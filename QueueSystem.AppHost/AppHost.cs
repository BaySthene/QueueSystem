var builder = DistributedApplication.CreateBuilder(args);

builder.AddProject<Projects.QueueSystem_WorkerService1>("queuesystem-workerservice1");
builder.AddProject<Projects.QueueSystem_RabbitMq_Api>("queuesystem-rabbitmq-api");

builder.Build().Run();
