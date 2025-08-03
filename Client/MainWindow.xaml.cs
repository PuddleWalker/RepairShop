using Newtonsoft.Json;
using RabbitMQ.Client;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Windows;
using Messages;
using RabbitMQ.Client.Events;

namespace RepairShop.Client
{
    public partial class MainWindow : Window
    {
        private RabbitMQProducer? _producer;

        public MainWindow()
        {
            InitializeComponent();
            CBoDevice.SelectionChanged += CheckPrice;
            CboRepairDifficulty.SelectionChanged += CheckPrice;
            this.Loaded += async (sender, e) => await InitializeRabbitMQAsync();
            TxtDate.Text = DateTime.Today.ToString("dd.MM.yyyy");
        }
        private void OnReplyReceived(Reply reply)
        {
            this.Dispatcher.Invoke(() =>
            {
                if (reply.action == Reply.Action.Price)
                {
                    TxtPrice.Text = $"{reply.Price} ₽";
                    TxtDate.Text = reply.CompletionDate.ToString("dd.MM.yyyy");
                }
                else if (reply.action == Reply.Action.Data)
                {
                    CBoDevice.ItemsSource = reply.Devices;
                    CBoDevice.SelectedIndex = 0;
                    CboRepairDifficulty.ItemsSource = reply.RepairDifficulties;
                    CboRepairDifficulty.SelectedIndex = 0;
                }
            });
        }
        private async Task InitializeRabbitMQAsync()
        {
            try
            {
                _producer = new RabbitMQProducer();
                await _producer.InitializeAsync();
                _producer.OnReplyReceived += OnReplyReceived;
                var message = new OrderMessage
                {
                    action = OrderMessage.Action.GetData,
                };

                try
                {
                    await _producer.SendOrderMessage(message);
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Ошибка отправки: {ex.Message}");
                }
            }
            catch (Exception ex)
            {
                MessageBox.Show(
                    $"Не удалось подключиться к RabbitMQ!\nОшибка: {ex.Message}",
                    "Ошибка подключения",
                    MessageBoxButton.OK,
                    MessageBoxImage.Error);
            }
        }

        private async void Send_Click(object sender, RoutedEventArgs e)
        {
            if (_producer == null)
            {
                MessageBox.Show("RabbitMQ не инициализирован. Проверьте подключение.");
                return;
            }

            if (string.IsNullOrEmpty(TxtName.Text) || string.IsNullOrEmpty(TxtPhone.Text))
            {
                MessageBox.Show("Введите корректные значения!");
                return;
            }

            var message = new OrderMessage
            {
                action = OrderMessage.Action.Order,
                CustomerName = TxtName.Text.Trim(),
                PhoneNumber = TxtPhone.Text.Trim(),
                Email = TxtEmail.Text.Trim(),
                Device = CBoDevice.SelectedValue.ToString() ?? "",
                RepairDifficulty = CboRepairDifficulty.SelectedValue.ToString() ?? ""
            };

            try
            {
                await _producer.SendOrderMessage(message);
            }
            catch (Exception ex)
            {
                MessageBox.Show($"Ошибка отправки: {ex.Message}");
            }
        }

        private async void CheckPrice(object sender, System.Windows.Controls.SelectionChangedEventArgs e)
        {
            if (_producer == null)
            {
                MessageBox.Show("RabbitMQ не инициализирован. Проверьте подключение.");
                return;
            }
            if (CboRepairDifficulty.SelectedValue != null && CBoDevice.SelectedValue != null)
            {
                var message = new OrderMessage
                {
                    action = OrderMessage.Action.GetPrice,
                    RepairDifficulty = CboRepairDifficulty.SelectedValue.ToString() ?? "",
                    Device = CBoDevice.SelectedValue.ToString() ?? ""
                };

                try
                {
                    await _producer.SendOrderMessage(message);
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Ошибка отправки: {ex.Message}");
                }
            }
        }
    }

    public class RabbitMQProducer
    {
        private IConnection? _connection;
        private IChannel? _channel;
        private string replyQueueName;

        public event Action<Reply> OnReplyReceived;

        public async Task InitializeAsync()
        {
            var factory = new ConnectionFactory { HostName = "localhost" };
            _connection = await factory.CreateConnectionAsync();
            _channel = await _connection.CreateChannelAsync();

            replyQueueName = $"client_reply_{Guid.NewGuid()}";
            await _channel.QueueDeclareAsync(
                queue: replyQueueName,
                durable: false,
                exclusive: true,
                autoDelete: false,
                arguments: null);

            await StartListeningForReplies();
        }
        private async Task StartListeningForReplies()
        {
            var consumer = new AsyncEventingBasicConsumer(_channel);
            consumer.ReceivedAsync += (sender, ea) =>
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                var reply = JsonConvert.DeserializeObject<Reply>(json);
                OnReplyReceived?.Invoke(reply);
                
                return Task.CompletedTask;
            };

            await _channel.BasicConsumeAsync(replyQueueName, autoAck: true, consumer);
        }
        public async Task SendOrderMessage(OrderMessage message)
        {
            if (_channel is not { IsOpen: true })
                throw new InvalidOperationException("Канал RabbitMQ закрыт");
            message.ReplyQueue = replyQueueName;
            var json = JsonConvert.SerializeObject(message);
            var body = System.Text.Encoding.UTF8.GetBytes(json);

            await _channel.BasicPublishAsync(
                exchange: "",
                routingKey: "order_queue",
                body: body);
        }
    }
}