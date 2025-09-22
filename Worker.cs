using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using ServicioSensorica.Data;
using ServicioSensorica.Models;
using System.IO.Ports;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using System.Net.Http.Json;
using Microsoft.AspNetCore.SignalR.Client;

namespace ServicioSensorica.Worker
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;
        private SerialPort? _serialPort;
        private HubConnection _connection;

        private Dictionary<string, int> actuadores = new()
        {
            { "Sumidero", 0 },
            { "Ventilador", 0 },
            { "Extractor", 0 },
            { "Activo", 0 }
        };

        public Worker(ILogger<Worker> logger, IServiceScopeFactory scopeFactory)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            
            var connection = new HubConnectionBuilder()
                .WithUrl("http://localhost:5005/Hubs/Actuators")
                .WithAutomaticReconnect()
                .Build();

            connection.On<string, string>("ReceiveCommand", async (device, state) =>
            {
                _logger.LogInformation("Comando recibido desde backend: {device} -> {state}", device, state);
                await EjecutarComando(device, state, stoppingToken);
            });

            try
            {
                await connection.StartAsync(stoppingToken);
                _logger.LogInformation("Conectado a SignalR en backend");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error conectando con SignalR. Reintento en 5 segundos...");
                await Task.Delay(5000, stoppingToken);
            }

            // 4. Tu bucle principal original
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // Intentar abrir el puerto si no está abierto
                    if (_serialPort == null || !_serialPort.IsOpen)
                    {
                        _serialPort = new SerialPort("COM5", 9600)
                        {
                            NewLine = "\r\n",
                            ReadTimeout = 30000
                        };

                        _serialPort.Open();
                        _logger.LogInformation("Puerto serial conectado.");
                    }

                    // Lanzar PING en paralelo
                    _ = Task.Run(async () =>
                    {
                        while (!stoppingToken.IsCancellationRequested && _serialPort?.IsOpen == true)
                        {
                            try
                            {
                                _serialPort.WriteLine("PING");
                                _logger.LogInformation("PING enviado al Arduino");
                            }
                            catch (Exception ex)
                            {
                                _logger.LogError(ex, "Error enviando PING");
                            }

                            await Task.Delay(10000, stoppingToken);  // 10 segundos
                        }
                    }, stoppingToken);

                    // Bucle de lectura de mediciones
                    while (!stoppingToken.IsCancellationRequested && _serialPort?.IsOpen == true)
                    {
                        try
                        {
                            string? json = _serialPort.ReadLine();
                            _logger.LogInformation("Datos crudos recibidos: {json}", json);

                            if (!string.IsNullOrWhiteSpace(json))
                            {
                                // Si empieza con CAMBIO: es mensaje de cambio de estado
                                if (json.StartsWith("CAMBIO:"))
                                {
                                    await ProcessCambioAsync(json, stoppingToken);
                                }
                                else
                                {
                                    // Si no, lo tratamos como JSON de mediciones
                                    await ProcessJsonAsync(json, stoppingToken);
                                }
                            }
                        }
                        catch (TimeoutException)
                        {
                            _logger.LogWarning("Timeout esperando datos desde el puerto serial...");
                        }
                        catch (IOException)
                        {
                            _logger.LogWarning("Conexión serial perdida. Intentando reconectar...");
                            CerrarPuerto();
                            break; // Salimos para que el while externo intente reconectar
                        }
                        catch (Exception ex)
                        {
                            _logger.LogError(ex, "Error leyendo datos del puerto serial");
                        }

                        await Task.Delay(200, stoppingToken);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error general en ExecuteAsync");
                    CerrarPuerto();
                    await Task.Delay(3000, stoppingToken);
                }
            }
        }


        private async Task ProcessCambioAsync(string message, CancellationToken stoppingToken)
        {
            try
            {
                var Notify1 = new Guid();
                var partes = message.Split(':');
                if (partes.Length != 3)
                {
                    _logger.LogWarning("Formato inválido para mensaje de cambio: {message}", message);
                    return;
                }

                string actuador = partes[1];
                string estado = partes[2];

                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                // Buscar dispositivo
                var device = await db.Devices.FirstOrDefaultAsync(d => d.Device_Name == actuador, stoppingToken);
                if (device == null)
                {
                    _logger.LogWarning("Dispositivo {actuador} no encontrado en BD.", actuador);
                    return;
                }

                // Buscar estado en Device_Status
                var status = await db.Device_States.FirstOrDefaultAsync(s => s.State_Name == estado, stoppingToken);
                if (status == null)
                {
                    _logger.LogWarning("Estado {estado} no encontrado en BD.", estado);
                    return;
                }

                // Actualizar estado
                device.Device_StatusId = status.Id;
                db.Devices.Update(device);

                var impactType = await db.Impacts.FirstOrDefaultAsync(i => i.Impact_Type == "Nulo", stoppingToken);
                var systemType = await db.System_Types.FirstOrDefaultAsync(s => s.Id == device.System_TypeId, stoppingToken);

                if (impactType != null && systemType != null)
                {
                    var newEvent = new Event
                    {
                        Id = Guid.NewGuid(),
                        Date = DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss"),
                        Notification = $"El {device.Device_Name} fue: {status.State_Name}",
                        Visto = false,
                        DeviceId = device.Id,
                        ImpactId = impactType.Id,
                        System_TypeId = systemType.Id
                    };
                    db.Events.Add(newEvent);
                    Notify1 = newEvent.Id;
                }

                await db.SaveChangesAsync(stoppingToken);
                await NotificarBackend(Notify1);

                _logger.LogInformation("Estado de {actuador} actualizado a {estado}.", actuador, estado);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error procesando cambio de estado: {message}", message);
            }
        }

        private void CerrarPuerto()
        {
            try
            {
                if (_serialPort != null)
                {
                    if (_serialPort.IsOpen)
                        _serialPort.Close();
                    _serialPort.Dispose();
                }
            }
            catch { }
            finally
            {
                _serialPort = null;
            }
        }


        private async Task ProcessJsonAsync(string json, CancellationToken stoppingToken)
        {
            try
            {
                using var doc = JsonDocument.Parse(json);
                var root = doc.RootElement;
                var Notify2 = new List<Guid>();

                // 1. Revisar si viene fecha/hora en el JSON
                DateTime fechaHora;
                if (root.TryGetProperty("FechaHora", out JsonElement fechaHoraElem))
                {
                    actuadores["Activado"] = 0;
                    fechaHora = DateTime.Parse(fechaHoraElem.GetString()!); // usa la fecha del CSV
                }
                else
                {
                    actuadores["Activado"] = 1;
                    fechaHora = DateTime.Now;
                }

                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                foreach (var property in root.EnumerateObject())
                {

                    if (property.Name == "FechaHora") continue; 
                    string sensorName = property.Name;
                    var sensorData = property.Value;

                    decimal value = sensorData.GetProperty("valor").GetDecimal();
                    string unit = sensorData.GetProperty("unidad").GetString() ?? "";

                    //var device = await db.Devices.FirstOrDefaultAsync(d => d.Device_Name == sensorName, stoppingToken);
                    //var unitMeasurement = await db.Unit_Measurements.FirstOrDefaultAsync(u => u.Name == unit, stoppingToken);

                    var device = await db.Devices.FirstOrDefaultAsync(d => d.Device_Name == sensorName, stoppingToken);

                    if (device == null)
                    {
                        _logger.LogError($"No se encontró un dispositivo con nombre '{sensorName}' en la BD.");
                        continue; // o puedes crear el device si quieres
                    }

                    var measurementType = await db.Measurement_Types.FirstOrDefaultAsync(u => u.Name == sensorName, stoppingToken);

                    if (measurementType == null)
                    {
                        _logger.LogError($"No se encontró el tipo de medicion '{measurementType}' en la BD.");
                        continue; // o puedes crear la unidad
                    }

                    // Aquí debes resolver los GUID dinámicamente
                    //Guid deviceId = new Guid("D1FF627B-4CB5-44EB-B68A-74C113C50B60");
                    //Guid unitId = new Guid("9344da9c-dd72-4579-b95b-d8ff422c9e39");

                    var measurement = new Measurement
                    {
                        Id = Guid.NewGuid(),
                        Value = value,
                        Date = fechaHora.ToString("yyyy-MM-dd HH:mm:ss"),
                        DeviceId = device.Id,
                        Measurement_TypeId = measurementType.Id
                    };

                    db.Measurements.Add(measurement);

                    var impact = GetImpactForSensor(sensorName, value);
                    if (impact != null)
                    {
                        // Buscar ImpactId y System_TypeId en BD
                        var impactType = await db.Impacts.FirstOrDefaultAsync(i => i.Impact_Type == impact, stoppingToken);
                        var systemType = await db.System_Types.FirstOrDefaultAsync(s => s.Id == device.System_TypeId, stoppingToken);

                        if (impactType != null && systemType != null)
                        {
                            var newEvent = new Event
                            {
                                Id = Guid.NewGuid(),
                                Date = fechaHora.ToString("yyyy-MM-dd HH:mm:ss"),
                                Notification = $"{sensorName} fuera de rango: {value}, su impacto es: ({impact})",
                                Visto = false,
                                DeviceId = device.Id,
                                ImpactId = impactType.Id,
                                System_TypeId = systemType.Id
                            };
                            db.Events.Add(newEvent);                            
                            Notify2.Add(newEvent.Id);
                        }
                    }



                    _logger.LogInformation("Sensor {sensor}: {val} {unit} en {fecha}", sensorName, value, unit, fechaHora);
                }

                await db.SaveChangesAsync(stoppingToken);
                foreach (var id in Notify2)
                {
                    await NotificarBackend(id);
                }

                if(actuadores["Activado"] == 1)
                {
                    foreach (var property in root.EnumerateObject())
                    {
                        await actuatorAutomate(property.Name, property.Value.GetProperty("valor").GetDecimal(), stoppingToken);
                    }
                }

            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error procesando JSON recibido: {json}", json);
            }
        }

        public async Task NotificarBackend(Guid eventId)
        {
            var backendUrl = "http://localhost:5005/api/ApiEvent/Notify";

            // Ignora siempre el certificado solo para desarrollo local
            var handler = new HttpClientHandler
            {
                ServerCertificateCustomValidationCallback = HttpClientHandler.DangerousAcceptAnyServerCertificateValidator
            };

            using var client = new HttpClient(handler);
            try
            {
                var response = await client.PostAsJsonAsync(backendUrl, eventId);
                if (!response.IsSuccessStatusCode)
                {
                    _logger.LogError("Error notificando al backend: {status}", response.StatusCode);
                }
                else
                {
                    _logger.LogInformation("Notificación enviada correctamente para {eventId}", eventId);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error enviando notificación al backend");
            }
        }

          private string? GetImpactForSensor(string sensor, decimal value)
        {
            switch (sensor)
            {
                case "Nivel":
                    if (value == 1m) return "Alto";
                    break;

                case "HumedadAire": // Optimo en apicultura entre 30% y 35%
                    if (value >= 90m || value <= 30m) return "Alto";
                    if (value >= 80m || value <= 40m) return "Medio";
                    if (value >= 70m || value <= 50m) return "Bajo";
                    break;

                case "TemperaturaAire": // Optimo en apicultura entre 35 y 40 grados
                    if (value >= 29m || value <= 16m) return "Alto";
                    if (value >= 27m || value <= 18m) return "Medio";
                    if (value >= 25m || value <= 20m) return "Bajo";
                    break;

                case "TemperaturaAgua": // Optimo en apicultura entre 10 y 15 grados
                    if (value >= 22m || value <= 8m) return "Alto";
                    if (value >= 20m || value <= 10m) return "Medio";
                    if (value >= 18m || value <= 12m) return "Bajo";
                    break;

                case "Conductividad": // Optimo en apicultura entre 150 y 500 ppm
                    if (value >= 900m || value <= 50m) return "Alto";
                    if (value >= 700m || value <= 80m) return "Medio";
                    if (value >= 500m || value <= 130m) return "Bajo";
                    break;

                case "Turbidez": // Optimo en apicultura entre 0 y 5 NTU // pendiente
                    if (value > 20m) return "Alto";
                    if (value > 10m) return "Medio";
                    if (value > 5m) return "Bajo";
                    break;

                case "Ph": // Optimo en apicultura entre 6.5 y 7.5
                    if (value >= 9.5m || value <= 4.5m) return "Alto";
                    if (value >= 8.5m || value <= 5.5m) return "Medio";
                    if (value >= 7.5m || value <= 6.5m) return "Bajo";
                    break;

                case "OxigenoDisuelto": // Optimo en apicultura entre 5 y 10 mg/L
                    if (value >= 12m || value <= 4m) return "Alto";
                    if (value >= 10m || value <= 6m) return "Medio";
                    if (value >= 9m || value <= 7m) return "Bajo";
                    break;
            }

            return null; // sin impacto
        }

        private async Task updateState(string actuador, string estado, CancellationToken stoppingToken)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                // Buscar dispositivo
                var device = await db.Devices.FirstOrDefaultAsync(d => d.Device_Name == actuador, stoppingToken);
                if (device == null)
                {
                    _logger.LogWarning("Dispositivo {actuador} no encontrado en BD.", actuador);
                }

                // Buscar estado en Device_Status
                var status = await db.Device_States.FirstOrDefaultAsync(s => s.State_Name == estado, stoppingToken);
                if (status == null)
                {
                    _logger.LogWarning("Estado {estado} no encontrado en BD.", estado);
                }

                // Actualizar estado
                device.Device_StatusId = status.Id;
                db.Devices.Update(device);

                await db.SaveChangesAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error actualizando estado actuador en la BD");
            }
            
        }

        private async Task<bool> IsInAutoMode(string actuatorName, CancellationToken token)
        {
            using var scope = _scopeFactory.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            var actuator = await db.Devices.FirstOrDefaultAsync(a => a.Device_Name == actuatorName);

            var mode = await db.ActuatorModes
                .Where(m => m.DeviceId == actuator.Id)
                .Select(m => m.IsAutoMode)
                .FirstOrDefaultAsync(token);

            return mode;
        }

        private async Task actuatorAutomate(string sensor, decimal value, CancellationToken stoppingToken)
        {
            switch (sensor)
            {
                case "Nivel":
                    if (!await IsInAutoMode("Sumidero", stoppingToken))
                        break; // si está en manual, no hago nada

                    if (value == 1m)
                    {
                        _serialPort.WriteLine("a");
                        actuadores["Sumidero"] = 1;
                        await updateState("Sumidero", "Activo", stoppingToken);
                        break;
                    }

                    if (actuadores["Sumidero"] == 1)
                    {
                        _serialPort.WriteLine("1");
                        actuadores["Sumidero"] = 0;
                        await updateState("Sumidero", "Inactivo", stoppingToken);
                    }
                    break;

                case "HumedadAire":
                    if (!await IsInAutoMode("Extractor", stoppingToken) &&
                        !await IsInAutoMode("Ventilador", stoppingToken))
                        break;

                    if (value >= 80m || value <= 40m)
                    {
                        if (value >= 80m)
                        {
                            if (await IsInAutoMode("Extractor", stoppingToken))
                            {
                                actuadores["Extractor"] = 1;
                                _serialPort.WriteLine("e");
                                await updateState("Extractor", "Activo", stoppingToken);
                            }
                            if (await IsInAutoMode("Ventilador", stoppingToken))
                            {
                                actuadores["Ventilador"] = 0;
                                _serialPort.WriteLine("4");
                                await updateState("Ventilador", "Inactivo", stoppingToken);
                            }
                            break;
                        }
                    }

                    if (value >= 70m || value <= 50m)
                    {
                        if (value >= 70m)
                        {
                            if (await IsInAutoMode("Extractor", stoppingToken))
                            {
                                actuadores["Extractor"] = 0;
                                _serialPort.WriteLine("5");
                                await updateState("Extractor", "Inactivo", stoppingToken);
                            }
                            if (await IsInAutoMode("Ventilador", stoppingToken))
                            {
                                actuadores["Ventilador"] = 1;
                                _serialPort.WriteLine("d");
                                await updateState("Ventilador", "Activo", stoppingToken);
                            }
                            break;
                        }
                    }

                    if (await IsInAutoMode("Extractor", stoppingToken) &&
                        actuadores["Extractor"] == 1)
                    {
                        _serialPort.WriteLine("5");
                        actuadores["Extractor"] = 0;
                        await updateState("Extractor", "Inactivo", stoppingToken);
                    }

                    if (await IsInAutoMode("Ventilador", stoppingToken) &&
                        actuadores["Ventilador"] == 1)
                    {
                        _serialPort.WriteLine("4");
                        actuadores["Ventilador"] = 0;
                        await updateState("Ventilador", "Inactivo", stoppingToken);
                    }
                    break;

                case "TemperaturaAire":
                    if (!await IsInAutoMode("Extractor", stoppingToken) &&
                        !await IsInAutoMode("Ventilador", stoppingToken))
                        break;

                    if (value >= 27m || value <= 18m)
                    {
                        if (value >= 27m)
                        {
                            if (await IsInAutoMode("Extractor", stoppingToken))
                            {
                                actuadores["Extractor"] = 1;
                                _serialPort.WriteLine("e");
                                await updateState("Extractor", "Activo", stoppingToken);
                            }
                            if (await IsInAutoMode("Ventilador", stoppingToken))
                            {
                                actuadores["Ventilador"] = 0;
                                _serialPort.WriteLine("4");
                                await updateState("Ventilador", "Inactivo", stoppingToken);
                            }
                            break;
                        }
                    }

                    if (value >= 25m || value <= 20m)
                    {
                        if (value >= 25m)
                        {
                            if (await IsInAutoMode("Extractor", stoppingToken))
                            {
                                actuadores["Extractor"] = 0;
                                _serialPort.WriteLine("5");
                                await updateState("Extractor", "Inactivo", stoppingToken);
                            }
                            if (await IsInAutoMode("Ventilador", stoppingToken))
                            {
                                actuadores["Ventilador"] = 1;
                                _serialPort.WriteLine("d");
                                await updateState("Ventilador", "Activo", stoppingToken);
                            }
                            break;
                        }
                    }

                    if (await IsInAutoMode("Extractor", stoppingToken) &&
                        actuadores["Extractor"] == 1)
                    {
                        _serialPort.WriteLine("5");
                        actuadores["Extractor"] = 0;
                        await updateState("Extractor", "Inactivo", stoppingToken);
                    }

                    if (await IsInAutoMode("Ventilador", stoppingToken) &&
                        actuadores["Ventilador"] == 1)
                    {
                        _serialPort.WriteLine("4");
                        actuadores["Ventilador"] = 0;
                        await updateState("Ventilador", "Inactivo", stoppingToken);
                    }
                    break;

                case "TemperaturaAgua":
                    if (!await IsInAutoMode("Sumidero", stoppingToken))
                        break;

                    if (value >= 18m || value <= 12m)
                    {
                        if (value >= 18m)
                        {
                            _serialPort.WriteLine("a");
                            actuadores["Sumidero"] = 1;
                            await updateState("Sumidero", "Activo", stoppingToken);
                            break;
                        }
                    }

                    if (actuadores["Sumidero"] == 1)
                    {
                        _serialPort.WriteLine("1");
                        actuadores["Sumidero"] = 0;
                        await updateState("Sumidero", "Inactivo", stoppingToken);
                    }
                    break;
            }
        }

        private async Task EjecutarComando(string device, string state, CancellationToken stoppingToken)
        {
            try
            {
                if (_serialPort == null || !_serialPort.IsOpen)
                {
                    _logger.LogError("Puerto serial no disponible para ejecutar comando");
                    return;
                }

                string comando = ObtenerComando(device, state);
                if (comando == null)
                {
                    _logger.LogWarning("No se encontró comando para {device} con estado {state}", device, state);
                    return;
                }

                _serialPort.WriteLine(comando);
                await updateState(device, state, stoppingToken);

                _logger.LogInformation("Comando {comando} ejecutado en {device}", comando, device);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error ejecutando comando para {device}", device);
            }
        }

        private string? ObtenerComando(string device, string state)
        {
            return (device, state) switch
            {
                ("Ventilador", "Activo") => "d",
                ("Ventilador", "Inactivo") => "4",
                ("Sumidero", "Activo") => "a",
                ("Sumidero", "Inactivo") => "1",
                ("Hidroponia", "Activo") => "b",
                ("Hidroponia", "Inactivo") => "2",
                ("Oxigeno", "Activo") => "c",
                ("Oxigeno", "Inactivo") => "3",
                ("Extractor", "Activo") => "e",
                ("Extractor", "Inactivo") => "5",
                ("Dosificador1", "Activo") => "x",
                ("Dosificador1", "Inactivo") => "z",
                ("Dosificador2", "Activo") => "y",
                ("Dosificador2", "Inactivo") => "w",
                ("Luces", "Activo") => "l",
                ("Luces", "Inactivo") => "o",
                _ => null
            };
        }


    }
}
