using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using ServicioSensorica.Data;
using ServicioSensorica.Models;
using System.IO.Ports;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;

namespace ServicioSensorica.Worker
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly IServiceScopeFactory _scopeFactory;
        private SerialPort? _serialPort;

        public Worker(ILogger<Worker> logger, IServiceScopeFactory scopeFactory)
        {
            _logger = logger;
            _scopeFactory = scopeFactory;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // Intentar abrir el puerto
                    if (_serialPort == null || !_serialPort.IsOpen)
                    {
                        _serialPort = new SerialPort("COM7", 9600)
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

                    // Bucle de lectura
                    while (!stoppingToken.IsCancellationRequested && _serialPort?.IsOpen == true)
                    {
                        try
                        {
                            string? json = _serialPort.ReadLine();
                            _logger.LogInformation("Datos crudos recibidos: {json}", json);

                            if (!string.IsNullOrWhiteSpace(json))
                                await ProcessJsonAsync(json, stoppingToken);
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
                    await Task.Delay(3000, stoppingToken); // Esperar antes de reintentar
                }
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

                // 1. Revisar si viene fecha/hora en el JSON
                DateTime fechaHora;
                if (root.TryGetProperty("FechaHora", out JsonElement fechaHoraElem))
                {
                    fechaHora = DateTime.Parse(fechaHoraElem.GetString()!); // usa la fecha del CSV
                }
                else
                {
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

                    var unitMeasurement = await db.Unit_Measurements.FirstOrDefaultAsync(u => u.Name == unit, stoppingToken);

                    if (unitMeasurement == null)
                    {
                        _logger.LogError($"No se encontró la unidad '{unitMeasurement}' en la BD.");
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
                        Unit_MeasurementId = unitMeasurement.Id
                    };

                    db.Measurements.Add(measurement);
                    _logger.LogInformation("Sensor {sensor}: {val} {unit} en {fecha}", sensorName, value, unit, fechaHora);
                }

                await db.SaveChangesAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error procesando JSON recibido: {json}", json);
            }
        }
    }
}
