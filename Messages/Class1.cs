namespace Messages
{
    public class OrderMessage
    {
        public enum Action
        {
            Order,
            GetData,
            GetPrice
        }
        public string ReplyQueue { get; set; } = "";
        public Action action { get; set; } = new();
        public string CustomerName { get; set; } = "";
        public string PhoneNumber { get; set; } = "";
        public string? Email { get; set; }
        public string Device { get; set; } = "";
        public string RepairDifficulty { get; set; } = "";
    }
    public class Reply
    {
        public enum Action
        {
            Price,
            Data,
        }
        public bool isCorrect { get; set; }
        public Action action { get; set; }
        public List<string> Devices { get; set; }
        public List<string> RepairDifficulties { get; set; }
        public string Price { get; set; }
        public DateTime CompletionDate { get; set; }
    }
}
