using System;
using System.Collections.Generic;
using System.Text;

namespace LightWeightKafka.Core
{
    internal class Murmur2Algorithm
    {
        public static int HashToPartition(string data, int paritionCount)
        {
            return (int)(Hash(data) & 0x7fffffff) % paritionCount;
        }

        public static int HashToPartition(byte[] data, int paritionCount)
        {
            return (int)(Hash(data) & 0x7fffffff) % paritionCount;
        }

        public static UInt32 Hash(string data)
        {
            return Hash(Encoding.UTF8.GetBytes(data));
        }

        public static UInt32 Hash(Byte[] data)
        {
            return Hash(data, 0x9747b28c);
        }
        const UInt32 m = 0x5bd1e995;
        const Int32 r = 24;

        private static UInt32 Hash(Byte[] data, UInt32 seed)
        {
            Int32 length = data.Length;
            UInt32 h = seed ^ (UInt32)length;
            Int32 currentIndex = 0;
            while (length >= 4)
            {
                UInt32 k = (UInt32)(data[currentIndex++] | data[currentIndex++] << 8 | data[currentIndex++] << 16 | data[currentIndex++] << 24);
                //MM_MIX
                k *= m;
                k ^= k >> r;
                k *= m;

                h *= m;
                h ^= k;
                length -= 4;
            }
            /*
             switch (len) {
        case 3:
                h ^= tail[2] << 16;
        case 2:
                h ^= tail[1] << 8;
        case 1:
                h ^= tail[0];
                h *= m;
        };
             * */

            switch (length)
            {
                case 3:
                    h ^= (UInt32)(data[currentIndex + 2] << 16);
                    h ^= (UInt32)(data[currentIndex] | data[currentIndex + 1] << 8);
                    h *= m;
                    break;
                case 2:
                    h ^= (UInt32)(data[currentIndex] | data[currentIndex + 1] << 8);
                    h *= m;
                    break;
                case 1:
                    h ^= data[currentIndex];
                    h *= m;
                    break;
                default:
                    break;
            }

            // Do a few final mixes of the hash to ensure the last few
            // bytes are well-incorporated.

            h ^= h >> 13;
            h *= m;
            h ^= h >> 15;

            return h;
        }

    }
}
