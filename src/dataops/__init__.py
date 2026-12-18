"""DataOps 메달리온 프레임워크 공통 라이브러리.

이 패키지는 Spark 세션에 의존하지 않는 순수 로직(메타 로딩, 스키마 계약, 품질 규칙)과
DataFrame 변환 함수(Silver 정제, Gold 비즈니스 로직)를 담는다.
모든 함수는 로컬 PySpark로 단위 테스트된다 (tests/unit).
"""

__version__ = "1.0.0"
