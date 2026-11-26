from app.port_pool import PortPool, PortPoolError


def test_parse_ranges_and_dedup():
    from app.config import parse_port_pool

    assert parse_port_pool("39610-39612,39700") == [39610, 39611, 39612, 39700]
    assert parse_port_pool(" 40002 , 40001-40002 ") == [40002, 40001]
    try:
        parse_port_pool("")
    except ValueError:
        pass
    else:  # pragma: no cover
        raise AssertionError("空端口池应报错")


def test_allocate_release_reuse():
    pool = PortPool([50001, 50002, 50003])
    p1 = pool.allocate("a")
    p2 = pool.allocate("b")
    assert (p1, p2) == (50001, 50002)
    assert pool.owner_of(50001) == "a"

    # 错误的属主不能释放
    assert pool.release(p1, "b") is False
    assert pool.owner_of(p1) == "a"

    assert pool.release(p1, "a") is True
    assert pool.owner_of(p1) is None
    # 释放后立即重新分配到同一端口
    assert pool.allocate("c") == 50001


def test_preferred_and_exclude_and_exhaustion():
    pool = PortPool([50011, 50012])
    assert pool.allocate("a", preferred=50012) == 50012
    # 已被占用的 preferred 回退到第一个空闲
    assert pool.allocate("b", preferred=50012) == 50011
    pool.release(50011, "b")
    # 排除集合跳过刚撞冲突的端口，两个端口都排除后耗尽
    try:
        pool.allocate("b", exclude={50011, 50012})
    except PortPoolError:
        pass
    else:  # pragma: no cover
        raise AssertionError("全部排除后应耗尽")

    # preferred 不在池中应报错
    try:
        pool.allocate("c", preferred=59999)
    except PortPoolError:
        pass
    else:  # pragma: no cover
        raise AssertionError("池外 preferred 应报错")
