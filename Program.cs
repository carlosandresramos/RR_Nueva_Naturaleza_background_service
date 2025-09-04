using Microsoft.EntityFrameworkCore;
using ServicioSensorica.Data;
using ServicioSensorica.Worker; // aquí importamos el namespace donde está la clase Worker

IHost host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        var connectionString = context.Configuration.GetConnectionString("DefaultConnection");

        services.AddDbContext<AppDbContext>(options =>
            options.UseSqlServer(connectionString));

        // Registramos el Worker
        services.AddHostedService<Worker>();
    })
    .Build();

await host.RunAsync();
