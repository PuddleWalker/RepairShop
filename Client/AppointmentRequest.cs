using System;

namespace RepairShop.Client.Models
{
    public class AppointmentRequest
    {
        public string ClientName { get; set; }
        public string ClientPhone { get; set; }
        public string DeviceType { get; set; }
        public string Brand { get; set; }
        public string Model { get; set; }
        public string SerialNumber { get; set; }
        public string Service { get; set; }
        public string RepairLevel { get; set; }
        public decimal PriceQuoted { get; set; }
        public DateTime AppointmentDate { get; set; }
    }
}