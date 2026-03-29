using SqlBus.Core.Models;
using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json;

namespace LightWeightKafka.Core
{
    internal static class MessageHelper
    {

        public static Message<byte[], byte[]> CreateMessage(string topicName, byte[] key, byte[] value)
        {
            return new Message<byte[], byte[]>
            {
                TopicName = topicName,
                Key = key,
                Value = value
            };
        }

        public static Message<byte[], byte[]> CreateMessage<TKey, TValue>(string topicName, TKey key, TValue value)
        {


            var newKey = SerializeToBytes(key);
            var newValue = SerializeToBytes(value)!;

            return new Message<byte[], byte[]> {
                TopicName = topicName,
                Key = newKey,
                Value = newValue
            };
        }


        public static TValue? Deserialize<TValue>(byte[]? bytes)
        {
            if (bytes == null) return default(TValue);
            if (typeof(TValue) == typeof(byte[])) return (TValue)(object)bytes;
            var str = Encoding.UTF8.GetString(bytes);
            if (typeof(TValue) == typeof(string))
            {
                return (TValue)(object)str;
            }
            return JsonSerializer.Deserialize<TValue>(str);
        }

        static byte[]? SerializeToBytes<T>(T obj)
        {
            if (obj == null) return null;
            if (obj is byte[] b) return b;
            if (obj is string s) return Encoding.UTF8.GetBytes(s);

            return Encoding.UTF8.GetBytes(JsonSerializer.Serialize(obj));
        }
    }
}
