using Microsoft.EntityFrameworkCore;
using Newtonsoft.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Collections.ObjectModel;
using System.Text;
using System.Windows;
using Server.Models;
using Messages;
using Azure.Core;

namespace RepairShop.Server
{
    public partial class MainWindow : Window
    {
        private readonly ObservableCollection<OrderViewModel> appointments;
        private readonly ElectronicsRepairContext context;
        private CancellationToken CancellationToken;
        private IConnection? _connection;
        private IChannel? _channel;
        public MainWindow()
        {
            InitializeComponent();
            appointments = new();
            DataGridAppointments.ItemsSource = appointments;
            context = new ElectronicsRepairContext();
            _ = StartAsync(CancellationToken);
            var orders = context.Orders
        .Include(o => o.Customer)
        .Include(o => o.Product)       
        .Include(o => o.Difficulty)    
        .ToList();

            foreach (var order in orders)
            {
                appointments.Add(MapToViewModel(order));
            }

            CancellationToken = CancellationToken.None;
        }
        private OrderViewModel MapToViewModel(Order order)
        {
            decimal price = (decimal)(order.Product.Price * order.Difficulty.DifficultyCoefficient);


            var category = context.ProductCategories
                .FirstOrDefault(pc => pc.CategoryId == order.Product.CategoryId);

            int baseDays = category?.BaseRepairDays ?? 1;
            int totalDays = (int)Math.Ceiling(order.Difficulty.TimeCoefficient * baseDays);
            DateTime completionDate = order.OrderDate?.AddDays(totalDays) ?? DateTime.Now.AddDays(totalDays);

            return new OrderViewModel
            {
                ClientName = order.Customer.Name,
                ClientPhone = order.Customer.Phone,
                Email = order.Customer.Email ?? "",

                Device = order.Product.Name,
                RepairDifficulty = order.Difficulty.Name,

                Price = price,
                CompletionDate = completionDate,

                Status = order.Status,
                OrderDate = order.OrderDate ?? DateTime.Now
            };
        }
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            try
            {
                var factory = new ConnectionFactory { HostName = "localhost" };
                _connection = await factory.CreateConnectionAsync(cancellationToken);
                _channel = await _connection.CreateChannelAsync(options: null, cancellationToken: cancellationToken);

                await _channel.QueueDeclareAsync(
                    queue: "order_queue",
                    durable: false,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null);

                var consumer = new AsyncEventingBasicConsumer(_channel);
                consumer.ReceivedAsync += async (sender, ea) =>
                {
                    try
                    {
                        var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                        try
                        {
                            var message = JsonConvert.DeserializeObject<OrderMessage>(json);
                            if (message != null)
                            {
                                switch (message.action)
                                {
                                    case OrderMessage.Action.GetData:
                                        {
                                            await GetDataAsync(message, ea.CancellationToken);
                                            break;
                                        }
                                    case OrderMessage.Action.GetPrice:
                                        {
                                            await GetPriceAsync(message, ea.CancellationToken);
                                            break;
                                        }
                                    case OrderMessage.Action.Order:
                                        {
                                            await SaveOrderAsync(message, ea.CancellationToken);
                                            break;
                                        }
                                    default:
                                        break;
                                }
                            }
                        }
                        catch (Exception ex)
                        {
                            MessageBox.Show($"Ошибка при обработке сообщения:{ex.Message}");
                        }
                    }
                    catch (Exception ex)
                    {
                        MessageBox.Show($"Ошибка: {ex.Message}");
                    }
                };

                await _channel.BasicConsumeAsync("order_queue", true, consumer);
            }
            catch (Exception ex)
            {
                MessageBox.Show($"Критическая ошибка при запуске Сервера:{ex.Message}");
                throw;
            }
        }
        private async Task GetDataAsync(OrderMessage message, CancellationToken ct)
        {
            var reply = new Reply
            {
                action = Reply.Action.Data,
                Devices = context.Products.Select(p => p.Name).ToList(),
                RepairDifficulties = context.RepairDifficulties.Select(p => p.Name).ToList(),
                Price = "",
                CompletionDate = new(),
            };
            var replyJson = JsonConvert.SerializeObject(reply);
            var body = Encoding.UTF8.GetBytes(replyJson);

            await _channel.BasicPublishAsync(
            exchange: "",
            routingKey: message.ReplyQueue,
                body: body
                );
        }
        private async Task GetPriceAsync(OrderMessage message, CancellationToken ct)
        {
            Product? device = context.Products.FirstOrDefault(p => p.Name == message.Device);
            RepairDifficulty? difficulty = context.RepairDifficulties.FirstOrDefault(rd => rd.Name == message.RepairDifficulty);
            Reply reply;
            if (device != null && difficulty != null)
            {
                string price = (device.Price * difficulty.DifficultyCoefficient).ToString() ?? "";
                DateTime completionDate = DateTime.Now.AddDays((int)Math.Ceiling(difficulty.TimeCoefficient * context.ProductCategories.FirstOrDefault(pc => pc.CategoryId == device.CategoryId).BaseRepairDays));
                reply = new Reply
                {
                    action = Reply.Action.Price,
                    Price = price,
                    CompletionDate = completionDate,
                    Devices = new(),
                    RepairDifficulties = new()
                };
            }
            else 
            {
                reply = new Reply
                {
                    action = Reply.Action.Price,
                    Price = "",
                    CompletionDate = new(),
                    Devices = new(),
                    RepairDifficulties = new()
                };
            }

            var replyJson = JsonConvert.SerializeObject(reply);
            var body = Encoding.UTF8.GetBytes(replyJson);

            await _channel.BasicPublishAsync(
                exchange: "",
                routingKey: message.ReplyQueue,
                body: body
                );
        }
        private async Task SaveOrderAsync(OrderMessage message, CancellationToken ct)
        {
            using var context = new ElectronicsRepairContext();
            context.Database.EnsureCreated();
            var customer = await context.Customers
                .FirstOrDefaultAsync(c => c.Phone == message.PhoneNumber, ct);

            if (customer == null)
            {
                int nextId = await context.Customers.MaxAsync(c => c.CustomerId) + 1;
                customer = new Customer
                {
                    CustomerId = nextId,
                    Name = message.CustomerName,
                    Phone = message.PhoneNumber,
                    Email = message.Email,
                };
                context.Customers.Add(customer);
                await context.SaveChangesAsync(ct);

                customer = await context.Customers.FindAsync(customer.CustomerId);

            }
            else if (string.IsNullOrEmpty(customer.Email) && !string.IsNullOrEmpty(message.Email))
            {
                customer.Email = message.Email;
                await context.SaveChangesAsync(ct);
                customer = await context.Customers.FindAsync(customer.CustomerId);
            }

            Product? product = context.Products.FirstOrDefault(p => p.Name == message.Device);
            RepairDifficulty? difficulty = context.RepairDifficulties.FirstOrDefault(rd => rd.Name == message.RepairDifficulty);

            if (product != null && difficulty != null)
            {

                int nextId = await context.Orders.AnyAsync()
    ? await context.Orders.MaxAsync(c => c.OrderId) + 1
    : 1;
                var order = new Order
                {
                    OrderId = nextId,
                    CustomerId = customer.CustomerId,
                    ProductId = product.ProductId,
                    DifficultyId = difficulty.DifficultyId,
                    OrderDate = DateTime.Now,
                };
                context.Orders.Add(order);
                this.Dispatcher.Invoke(() =>
                {
                    appointments.Add(MapToViewModel(order));
                });
                await context.SaveChangesAsync(ct);
            }
        }
        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        private void Window_Closed(object sender, EventArgs e)
        {
            _channel?.DisposeAsync().GetAwaiter().GetResult();
            _connection?.DisposeAsync().GetAwaiter().GetResult();
        }

        public class OrderViewModel
        {
            public string ClientName { get; set; } = null!;
            public string ClientPhone { get; set; } = null!;
            public string Email { get; set; } = null!;

            public string Device { get; set; } = null!;
            public string RepairDifficulty { get; set; } = null!;

            public decimal Price { get; set; }
            public DateTime CompletionDate { get; set; }

            public string Status { get; set; } = null!;
            public DateTime OrderDate { get; set; }
        }
    }
}