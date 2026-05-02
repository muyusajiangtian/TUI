from collections import deque
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from monitor import ASCIIChart


def test_chart():
    print("=" * 60)
    print("Testing ASCIIChart.generate()")
    print("=" * 60)
    
    test_data = deque([10, 15, 12, 20, 25, 18, 22, 30, 28, 35])
    test_data2 = deque([5, 5, 5, 5, 5])
    test_data3 = deque([80, 85, 78, 90, 88, 92, 85, 87])
    
    print("\nTest 1: Normal data (10-35%)")
    print("-" * 60)
    chart1 = ASCIIChart.generate(test_data, height=5, width=20)
    print(chart1)
    
    print("\n\nTest 2: Flat data (all 5%)")
    print("-" * 60)
    chart2 = ASCIIChart.generate(test_data2, height=5, width=10)
    print(chart2)
    
    print("\n\nTest 3: High data (78-92%)")
    print("-" * 60)
    chart3 = ASCIIChart.generate(test_data3, height=5, width=15)
    print(chart3)
    
    print("\n\nTest 4: Simple chart (for network)")
    print("-" * 60)
    chart4 = ASCIIChart._generate_simple_chart(test_data, height=3, width=20)
    print(chart4)
    
    print("\n" + "=" * 60)
    print("Test completed!")
    print("=" * 60)


if __name__ == "__main__":
    test_chart()
